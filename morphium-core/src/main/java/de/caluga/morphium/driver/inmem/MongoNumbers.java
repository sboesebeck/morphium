package de.caluga.morphium.driver.inmem;

import org.bson.types.Decimal128;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The number types of mongod's aggregation arithmetic: int, long, double and decimal. The result has the widest type of the
 * operands; an int that overflows becomes a long, a long that overflows a double. Decimals are computed as decimals, not through
 * double.
 */
public final class MongoNumbers {

    /** the kind of a number, ordered by width */
    public static final int INT = 0;
    public static final int LONG = 1;
    public static final int DOUBLE = 2;
    public static final int DECIMAL = 3;

    /** mongod takes 15 significant digits of a double that meets a decimal, but all of them in $sum and $avg */
    private static final MathContext FROM_DOUBLE = new MathContext(15);

    private MongoNumbers() {
    }

    /** the truth of a value as mongod takes it: false, null and every numeric zero are false, everything else is true, NaN too */
    public static boolean isTrue(Object value) {
        if (value instanceof Number n) {
            return n instanceof BigDecimal d ? d.signum() != 0 : n.doubleValue() != 0;
        }

        return value != null && !Boolean.FALSE.equals(value);
    }

    public static int kind(Number n) {
        if (n instanceof Integer || n instanceof Short || n instanceof Byte || n instanceof AtomicInteger) {
            return INT;
        }

        if (n instanceof Long || n instanceof AtomicLong) {
            return LONG;
        }

        if (n instanceof BigDecimal || n instanceof Decimal128 || n instanceof BigInteger) {
            return DECIMAL;
        }

        return DOUBLE;
    }

    /** {@code null} for NaN, the infinities and the Decimal128 values without a BigDecimal */
    public static BigDecimal toDecimal(Number n) {
        if (n instanceof BigDecimal b) {
            return b;
        }

        if (n instanceof BigInteger i) {
            return new BigDecimal(i);
        }

        if (n instanceof Decimal128 d) {
            try {
                return d.bigDecimalValue();
            } catch (ArithmeticException e) {
                return null;
            }
        }

        if (kind(n) != DOUBLE) {
            return BigDecimal.valueOf(n.longValue());
        }

        double d = n.doubleValue();

        if (!Double.isFinite(d)) {
            return null;
        }

        BigDecimal ret = new BigDecimal(d, FROM_DOUBLE);
        return ret.signum() != 0 && ret.precision() < 15 ? ret.setScale(ret.scale() + 15 - ret.precision()) : ret;
    }

    /** a whole number that fits an int is an int, otherwise it stays a long */
    public static Number narrow(long value) {
        if (value == (int) value) {
            return (int) value;
        }

        return value;
    }

    public static Number add(Number a, Number b) {
        int kind = Math.max(kind(a), kind(b));

        if (kind == DECIMAL) {
            BigDecimal x = toDecimal(a);
            BigDecimal y = toDecimal(b);

            if (x != null && y != null) {
                return x.add(y, MathContext.DECIMAL128);
            }
        } else if (kind != DOUBLE) {
            long x = a.longValue();
            long y = b.longValue();
            long r = x + y;

            if (((x ^ r) & (y ^ r)) >= 0) {
                return kind == INT ? narrow(r) : (Number) r;
            }
        }

        return a.doubleValue() + b.doubleValue();
    }

    public static Number subtract(Number a, Number b) {
        int kind = Math.max(kind(a), kind(b));

        if (kind == DECIMAL) {
            BigDecimal x = toDecimal(a);
            BigDecimal y = toDecimal(b);

            if (x != null && y != null) {
                return x.subtract(y, MathContext.DECIMAL128);
            }
        } else if (kind != DOUBLE) {
            long x = a.longValue();
            long y = b.longValue();
            long r = x - y;

            if (((x ^ y) & (x ^ r)) >= 0) {
                return kind == INT ? narrow(r) : (Number) r;
            }
        }

        return a.doubleValue() - b.doubleValue();
    }

    public static Number multiply(Number a, Number b) {
        int kind = Math.max(kind(a), kind(b));

        if (kind == DECIMAL) {
            BigDecimal x = toDecimal(a);
            BigDecimal y = toDecimal(b);

            if (x != null && y != null) {
                return x.multiply(y, MathContext.DECIMAL128);
            }
        } else if (kind != DOUBLE) {
            long x = a.longValue();
            long y = b.longValue();
            long r = x * y;

            if (Math.multiplyHigh(x, y) == (r >> 63)) {
                return kind == INT ? narrow(r) : (Number) r;
            }
        }

        return a.doubleValue() * b.doubleValue();
    }

    /**
     * $sum and $avg: values that are no numbers do not count. Doubles are summed with compensation as mongod does
     * (0.1 + 0.2 + 0.3 is 0.6), whole numbers exactly; the type is int as long as only ints were added and the total fits.
     */
    public static final class Sum {
        private long whole;
        private double sum;
        private double compensation;
        private BigDecimal decimal;
        private int kind = INT;
        private long count;

        public void add(Object value) {
            if (!(value instanceof Number n)) {
                return;
            }

            count++;
            int k = kind(n);

            if (k == DECIMAL) {
                BigDecimal d = toDecimal(n);

                if (d == null) {
                    // an infinite or NaN decimal: summed as a double, the result stays a decimal
                    addDouble(n.doubleValue());
                } else {
                    decimal = decimal == null ? d : decimal.add(d, MathContext.DECIMAL128);
                }
            } else if (k == DOUBLE) {
                addDouble(n.doubleValue());
            } else {
                long v = n.longValue();
                long r = whole + v;

                if (((whole ^ r) & (v ^ r)) < 0) {
                    // the total leaves the range of a long
                    k = DOUBLE;
                    addDouble(v);
                } else {
                    whole = r;
                }
            }

            kind = Math.max(kind, k);
        }

        private void addDouble(double v) {
            double t = sum + v;

            if (Math.abs(sum) >= Math.abs(v)) {
                compensation += (sum - t) + v;
            } else {
                compensation += (v - t) + sum;
            }

            sum = t;
        }

        private double doubleTotal() {
            double fractional = Double.isFinite(sum) ? sum + compensation : sum;
            return whole + fractional;
        }

        private Number decimalTotal() {
            // an infinite or NaN value decides the result, whatever the decimals add up to
            if (!Double.isFinite(sum)) {
                return Double.isNaN(sum) ? Decimal128.NaN : sum > 0 ? Decimal128.POSITIVE_INFINITY : Decimal128.NEGATIVE_INFINITY;
            }

            BigDecimal ret = (decimal == null ? BigDecimal.ZERO : decimal).add(BigDecimal.valueOf(whole));
            double fractional = sum + compensation;

            if (fractional != 0) {
                ret = ret.add(new BigDecimal(fractional, MathContext.DECIMAL128), MathContext.DECIMAL128);
            }

            return ret;
        }

        /** the value of $sum; the int 0 when nothing was added */
        public Number total() {
            if (kind == DECIMAL) {
                return decimalTotal();
            }

            if (kind == DOUBLE) {
                return doubleTotal();
            }

            return kind == INT ? narrow(whole) : (Number) whole;
        }

        /** the value of $avg: a double or a decimal, {@code null} when nothing was added */
        public Number average() {
            if (count == 0) {
                return null;
            }

            if (kind == DECIMAL) {
                Number total = decimalTotal();
                return total instanceof BigDecimal d ? d.divide(BigDecimal.valueOf(count), MathContext.DECIMAL128) : total;
            }

            return doubleTotal() / count;
        }
    }
}
