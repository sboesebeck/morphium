package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.MongoMaxKey;
import de.caluga.morphium.driver.bson.MongoMinKey;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link BsonOrder} without a driver around it (MOR-151): the order of the types, the same-class shortcuts against the general path, and the numbers that need care. */
@Tag("inmemory")
public class BsonSortOrderTest {

    private static final long TWO_53 = 9007199254740992L;

    /** an AtomicLong is the long it holds: exact past 2^53, where a comparison via doubleValue() merges neighbours */
    @Test
    void anAtomicLongIsComparedAsTheLongItHolds() {
        AtomicLong atomic = new AtomicLong(TWO_53 + 1);
        assertEquals(1, BsonOrder.compare(atomic, (double) TWO_53), "2^53+1 is larger than the double 2^53");
        assertEquals(-1, BsonOrder.compare((double) TWO_53, atomic));
        assertEquals(1, BsonOrder.compare(atomic, TWO_53), "2^53+1 is larger than the long 2^53");
        assertEquals(0, BsonOrder.compare(atomic, TWO_53 + 1), "equal to the long of its value");
        assertEquals(0, BsonOrder.compare(TWO_53 + 1, atomic));
        assertEquals(1, BsonOrder.compare(atomic, new AtomicLong(TWO_53)), "two AtomicLongs that share one double");
        assertEquals(-1, BsonOrder.compare(new AtomicLong(TWO_53), atomic));
        assertEquals(0, BsonOrder.compare(atomic, new AtomicLong(TWO_53 + 1)));
        assertEquals(1, BsonOrder.compare(atomic, new BigDecimal(TWO_53)), "against a decimal");
        assertEquals(0, BsonOrder.compare(atomic, new BigDecimal(TWO_53).add(BigDecimal.ONE)));
        assertEquals(-1, BsonOrder.compare(atomic, TWO_53 + 1.5e3), "against a larger double");
        assertEquals(0, BsonOrder.compare(new AtomicInteger(7), 7L));
        assertEquals(-1, BsonOrder.compare(new AtomicInteger(7), 7.5));
        // the same answer from the method the matcher and the index use, and from the sort
        assertEquals(1, QueryHelper.compareNumbers(atomic, (double) TWO_53));
        assertEquals(1, QueryHelper.compareNumbers(atomic, TWO_53));
        assertEquals(1, InMemoryDriver.compareSortValues(atomic, (double) TWO_53));
        // and the hash key of an index is the one of the long
        assertEquals(QueryHelper.normalizeNumeric(TWO_53 + 1), QueryHelper.normalizeNumeric(atomic));
    }

    /** a float is the double the wire driver writes for it */
    @Test
    void aFloatIsComparedAsADouble() {
        assertEquals(0, BsonOrder.compare(1.5f, 1.5));
        assertEquals(1, BsonOrder.compare(0.1f, 0.1), "the float 0.1 is a little more than the double 0.1");
        assertEquals(QueryHelper.normalizeNumeric(1.5), QueryHelper.normalizeNumeric(1.5f));
    }

    private static List<Object> ascending() {
        return Arrays.asList(new MongoMinKey(), BsonOrder.EMPTY_ARRAY_KEY, null, -1.5, 0, 1L, 1.5, new BigDecimal("2"), Long.MAX_VALUE, "", "a", "b", Doc.of(), Doc.of("a", 1), Doc.of("a", 2),
                             Doc.of("b", 0), Doc.of("a", "s"), List.of(), List.of(1), List.of(1, 2), List.of("a"), new byte[0], new byte[] {1}, new byte[] {(byte) 200}, new byte[] {1, 2},
                             new ObjectId("64b0000000000000000000a1"), new MorphiumId("64b0000000000000000000a2"), new ObjectId("64b0000000000000000000a3"), false, true, new Date(1),
                             new Date(2), new MongoTimestamp(1, 1), new MongoTimestamp(1, 2), Pattern.compile("a"), Pattern.compile("b"), new MongoMaxKey());
    }

    @Test
    void theTypesAreInTheOrderOfMongod() {
        List<Object> asc = ascending();

        for (int i = 0; i < asc.size(); i++) {
            for (int j = 0; j < asc.size(); j++) {
                assertEquals(Integer.compare(i, j), BsonOrder.compare(asc.get(i), asc.get(j)), i + " against " + j + ": " + asc.get(i) + " / " + asc.get(j));
            }
        }

        List<Object> shuffled = new ArrayList<>(asc);
        Collections.shuffle(shuffled, new Random(7));
        shuffled.sort(BsonOrder::compare);

        for (int i = 0; i < asc.size(); i++) {
            assertTrue(asc.get(i) == shuffled.get(i), "sorted back into the order at " + i);
        }
    }

    /** the shortcuts for two values of one class give the answer of the general path: the same values in a class the shortcut does not take */
    @Test
    void theSameClassShortcutsAgreeWithTheGeneralPath() {
        long[] longs = {Long.MIN_VALUE, -1, 0, 1, 2, TWO_53, TWO_53 + 1, Long.MAX_VALUE};

        for (long a : longs) {
            for (long b : longs) {
                int expected = Long.compare(a, b);
                assertEquals(expected, BsonOrder.compare(a, b), a + " / " + b);
                assertEquals(expected, BsonOrder.compare(a, new BigDecimal(b)), a + " / decimal " + b);

                if ((int) a == a && (int) b == b) {
                    assertEquals(expected, BsonOrder.compare((int) a, (int) b), "int " + a + " / " + b);
                    assertEquals(expected, BsonOrder.compare((int) a, b), "int " + a + " / long " + b);
                }
            }
        }

        double[] doubles = {Double.NEGATIVE_INFINITY, -1.5, -0.0, 0.0, 0.1, 1.0, Double.POSITIVE_INFINITY, Double.NaN};

        for (double a : doubles) {
            for (double b : doubles) {
                assertEquals(Integer.signum(Double.compare(a, b)), BsonOrder.compare(a, b), a + " / " + b);
            }
        }

        String[] strings = {"", "a", "A", "ab", "b", "\u00e4", "64b0000000000000000000a1"};

        for (String a : strings) {
            for (String b : strings) {
                int expected = Integer.signum(a.compareTo(b));
                assertEquals(expected, BsonOrder.compare(a, b), a + " / " + b);
                assertEquals(expected, BsonOrder.compare(a, new StringBuilder(b)), a + " / StringBuilder " + b);
            }
        }

        String[] hex = {"000000000000000000000000", "64b0000000000000000000a1", "64b0000000000000000000a2", "7fffffffffffffffffffffff", "800000000000000000000000", "ffffffffffffffffffffffff"};

        for (String a : hex) {
            for (String b : hex) {
                int expected = Integer.signum(a.compareTo(b));
                assertEquals(expected, BsonOrder.compare(new ObjectId(a), new ObjectId(b)), "ObjectId " + a + " / " + b);
                assertEquals(expected, BsonOrder.compare(new ObjectId(a), new MorphiumId(b)), "ObjectId " + a + " / MorphiumId " + b);
                assertEquals(expected, BsonOrder.compare(new MorphiumId(a), new MorphiumId(b)), "MorphiumId " + a + " / " + b);
            }
        }

        assertEquals(-1, BsonOrder.compare(false, true));
        assertEquals(0, BsonOrder.compare(true, true));
        assertEquals(-1, BsonOrder.compare(new Date(1), new Date(2)));
        assertEquals(0, BsonOrder.compare(new Date(2), new java.sql.Timestamp(2)));
    }
}
