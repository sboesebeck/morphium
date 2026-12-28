package de.caluga.morphium.objectmapping;

import de.caluga.morphium.driver.bson.MongoTimestamp;
import org.bson.types.Decimal128;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.temporal.ChronoField;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Reads a stored number into an integral target (#578). A server can hold an int32, an int64, a double or a decimal128 where Morphium wrote an int64, because mongosh, another
 * driver or a raw update wrote it. A number that does not fit (a fraction, NaN, an infinity, out of range) is refused like {@link ShortMapper} does it: no truncation, no wrap.
 * A value that is no number is not this class's business, the caller's cast raises the {@link ClassCastException}.
 */
public final class NumberRead {

    private NumberRead() {
    }

    /** A stored value as a number: a BSON timestamp stands for its raw 64 bit value, as the decoder returned it before 7.0. */
    static Number number(Object stored) {
        return stored instanceof MongoTimestamp ts ? Long.valueOf(ts.getValue()) : (Number) stored;
    }

    /** @return the number as an int; {@link IllegalArgumentException} if it is no int */
    public static int toInt(Number n) {
        return (int) toLong(n, "int", Integer.MIN_VALUE, Integer.MAX_VALUE);
    }

    /** @return the number as a long; {@link IllegalArgumentException} if it is no long */
    public static long toLong(Number n) {
        return toLong(n, "long", Long.MIN_VALUE, Long.MAX_VALUE);
    }

    static long epochDay(Number n) {
        return toLong(n, "epoch day", ChronoField.EPOCH_DAY.range().getMinimum(), ChronoField.EPOCH_DAY.range().getMaximum());
    }

    static long nanoOfDay(Number n) {
        return toLong(n, "nano of day", ChronoField.NANO_OF_DAY.range().getMinimum(), ChronoField.NANO_OF_DAY.range().getMaximum());
    }

    static long timestamp(Number n) {
        return toLong(n, "timestamp", Long.MIN_VALUE, Long.MAX_VALUE);
    }

    private static long toLong(Number n, String type, long min, long max) {
        long value;

        if (n instanceof Long || n instanceof Integer || n instanceof Short || n instanceof Byte || n instanceof AtomicLong || n instanceof AtomicInteger) {
            value = n.longValue();
        } else {
            try {
                if (n instanceof BigInteger big) {
                    value = big.longValueExact();
                } else if (n instanceof BigDecimal big) {
                    value = big.longValueExact();
                } else if (n instanceof Decimal128 decimal) {
                    value = exact(decimal);
                } else {
                    double d = n.doubleValue();

                    // NaN is unequal to itself; 2^63 is the first double above the long range
                    if (d != Math.rint(d) || d < -0x1p63 || d >= 0x1p63) {
                        throw refused(n, type);
                    }

                    value = (long) d;
                }
            } catch (ArithmeticException e) {
                throw refused(n, type);
            }
        }

        if (value < min || value > max) {
            throw refused(n, type);
        }

        return value;
    }

    private static long exact(Decimal128 decimal) {
        if (decimal.isNaN() || decimal.isInfinite()) {
            throw new ArithmeticException("no finite number");
        }

        BigDecimal value;

        try {
            value = decimal.bigDecimalValue();
        } catch (ArithmeticException e) {
            // of the finite values only the negative zero is refused, and that is the number zero
            return 0;
        }

        return value.longValueExact();
    }

    private static IllegalArgumentException refused(Number n, String type) {
        return new IllegalArgumentException("The number " + n + " is no " + type);
    }
}
