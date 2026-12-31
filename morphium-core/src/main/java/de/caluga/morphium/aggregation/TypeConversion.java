package de.caluga.morphium.aggregation;

import de.caluga.morphium.driver.inmem.MongoNumbers;

import java.math.BigDecimal;
import java.math.MathContext;

/** The conversions of values between BSON types, as the aggregation expressions of mongod do them. */
final class TypeConversion {
    private TypeConversion() {
    }

    /** a number as mongod writes it */
    static String numberToString(Number n) {
        return switch (MongoNumbers.kind(n)) {
            case MongoNumbers.INT, MongoNumbers.LONG -> Long.toString(n.longValue());
            case MongoNumbers.DOUBLE -> doubleToString(n.doubleValue());
            // BigDecimal and Decimal128 write the same text
            default -> n.toString();
        };
    }

    /** the shortest text that reads back, with an exponent below 1e-4 and from 1e16 on: 1, 0.1, 1e-07, 1e+20 */
    private static String doubleToString(double d) {
        if (!Double.isFinite(d)) {
            return Double.toString(d);
        }

        if (d == 0) {
            return 1 / d < 0 ? "-0" : "0";
        }

        BigDecimal shortest = BigDecimal.valueOf(d);
        // Java writes at least two digits, one can be enough (5e-324)
        BigDecimal oneDigit = shortest.round(new MathContext(1));

        if (oneDigit.doubleValue() == d) {
            shortest = oneDigit;
        }

        shortest = shortest.stripTrailingZeros();
        int exponent = shortest.precision() - shortest.scale() - 1;

        if (exponent >= -4 && exponent < 16) {
            return shortest.toPlainString();
        }

        String digits = shortest.unscaledValue().abs().toString();
        StringBuilder ret = new StringBuilder(shortest.signum() < 0 ? "-" : "").append(digits.charAt(0));

        if (digits.length() > 1) {
            ret.append('.').append(digits, 1, digits.length());
        }

        ret.append(exponent < 0 ? "e-" : "e+");

        if (Math.abs(exponent) < 10) {
            ret.append('0');
        }

        return ret.append(Math.abs(exponent)).toString();
    }
}
