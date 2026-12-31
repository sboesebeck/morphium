package de.caluga.morphium.objectmapping;

import de.caluga.morphium.driver.bson.MongoTimestamp;
import org.bson.types.Decimal128;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.temporal.ChronoField;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Reads a stored number into a numeric target (#578, #589). A server can hold an int32, an int64, a double or a decimal128 where Morphium wrote an int64, because mongosh, another
 * driver or a raw update wrote it. A number that does not fit (a fraction, NaN, an infinity, out of range) is refused like {@link ShortMapper} does it: no truncation, no wrap.
 * A {@code double} or {@code float} target rounds a decimal number as usual, but refuses an integer (int32, int64, {@link BigInteger}) that it cannot hold exactly, and a
 * finite number beyond its range.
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

    /** @return true for int, long, short, byte, float and double, primitive or boxed: the targets of {@link #toField(Number, Class)} */
    public static boolean isPlainNumber(Class<?> type) {
        return type == int.class || type == Integer.class || type == long.class || type == Long.class || type == double.class || type == Double.class
            || type == float.class || type == Float.class || type == short.class || type == Short.class || type == byte.class || type == Byte.class;
    }

    /**
     * A stored number for a plain numeric field or element (#589). An integral target refuses what does not fit. A {@code double} or {@code float} target rounds as
     * usual, large integers too (unlike a {@code SingleValueMapper}), and refuses only a finite number that would become an infinity.
     *
     * @param type one of the types of {@link #isPlainNumber(Class)}
     * @return the number boxed as that type; {@link IllegalArgumentException} if it does not fit
     */
    public static Object toField(Number n, Class<?> type) {
        if (type == int.class || type == Integer.class) {
            return toInt(n);
        }

        if (type == long.class || type == Long.class) {
            return toLong(n);
        }

        if (type == short.class || type == Short.class) {
            return toShort(n);
        }

        if (type == byte.class || type == Byte.class) {
            return toByte(n);
        }

        boolean single = type == float.class || type == Float.class;

        // Decimal128 cannot convert NaN, the infinities and -0 itself; toDouble does
        double d = n instanceof Decimal128 ? toDouble(n) : n.doubleValue();
        float f = single ? (n instanceof Decimal128 ? (float) d : n.floatValue()) : 0;
        boolean finiteSource = n instanceof BigDecimal || n instanceof BigInteger || Double.isFinite(d);

        if (finiteSource && (single ? Float.isInfinite(f) : Double.isInfinite(d))) {
            throw refused(n, single ? "float" : "double");
        }

        if (single) {
            return f;
        }

        return d;
    }

    static short toShort(Number n) {
        return (short) toLong(n, "short", Short.MIN_VALUE, Short.MAX_VALUE);
    }

    static byte toByte(Number n) {
        return (byte) toLong(n, "byte", Byte.MIN_VALUE, Byte.MAX_VALUE);
    }

    /** @return the number as a {@link BigInteger} of the same value; {@link IllegalArgumentException} for a fraction, NaN or an infinity */
    static BigInteger toBigInteger(Number n) {
        if (n instanceof BigInteger big) {
            return big;
        }

        if (isIntegral(n)) {
            return BigInteger.valueOf(n.longValue());
        }

        try {
            if (n instanceof BigDecimal big) {
                return big.toBigIntegerExact();
            }

            if (n instanceof Decimal128 decimal) {
                if (decimal.isNaN() || decimal.isInfinite()) {
                    throw refused(n, "integer");
                }

                return finite(decimal).toBigIntegerExact();
            }

            double d = n.doubleValue();

            if (!Double.isFinite(d)) {
                throw refused(n, "integer");
            }

            return new BigDecimal(d).toBigIntegerExact();
        } catch (ArithmeticException e) {
            throw refused(n, "integer");
        }
    }

    static double toDouble(Number n) {
        if (isIntegral(n) || n instanceof BigInteger) {
            double d = n.doubleValue();
            requireExact(n, d, "double");
            return d;
        }

        if (n instanceof Decimal128 decimal) {
            if (decimal.isNaN()) {
                return Double.NaN;
            }

            if (decimal.isInfinite()) {
                return decimal.isNegative() ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
            }

            BigDecimal value = finite(decimal);
            // the only finite value with a sign that a BigDecimal loses is the negative zero
            return value.signum() == 0 && decimal.isNegative() ? -0.0 : inRange(n, value.doubleValue(), "double");
        }

        return n instanceof BigDecimal ? inRange(n, n.doubleValue(), "double") : n.doubleValue();
    }

    static float toFloat(Number n) {
        if (isIntegral(n) || n instanceof BigInteger) {
            float f = n.floatValue();
            requireExact(n, f, "float");
            return f;
        }

        double d = toDouble(n);
        float f = (float) d;

        if (Float.isInfinite(f) && Double.isFinite(d)) {
            throw refused(n, "float");
        }

        return f;
    }

    static char toChar(Number n) {
        return (char) toLong(n, "char", Character.MIN_VALUE, Character.MAX_VALUE);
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

        if (isIntegral(n)) {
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

        return finite(decimal).longValueExact();
    }

    private static BigDecimal finite(Decimal128 decimal) {
        try {
            return decimal.bigDecimalValue();
        } catch (ArithmeticException e) {
            // of the finite values only the negative zero is refused, and that is the number zero
            return BigDecimal.ZERO;
        }
    }

    private static boolean isIntegral(Number n) {
        return n instanceof Long || n instanceof Integer || n instanceof Short || n instanceof Byte || n instanceof AtomicLong || n instanceof AtomicInteger;
    }

    /** an integer must arrive in a floating point target as it is */
    private static void requireExact(Number integer, double converted, String type) {
        BigInteger value = integer instanceof BigInteger big ? big : BigInteger.valueOf(integer.longValue());

        if (!Double.isFinite(converted) || new BigDecimal(converted).compareTo(new BigDecimal(value)) != 0) {
            throw refused(integer, type);
        }
    }

    /** a finite decimal number beyond the range of the target would become an infinity */
    private static double inRange(Number source, double converted, String type) {
        if (Double.isInfinite(converted)) {
            throw refused(source, type);
        }

        return converted;
    }

    private static IllegalArgumentException refused(Number n, String type) {
        // the number is a value of a document and stays out of the message (MOR-186)
        return new ValueFreeRefusal("The number is no " + type);
    }
}
