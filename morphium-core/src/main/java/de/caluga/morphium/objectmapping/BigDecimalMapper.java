package de.caluga.morphium.objectmapping;

import de.caluga.morphium.driver.bson.MongoTimestamp;
import java.math.BigDecimal;
import java.util.function.BooleanSupplier;

import org.bson.types.Decimal128;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@code BigDecimal} field. With {@code ObjectMappingSettings.useBsonDecimal128} (default
 * {@code false} in 7.x) the value is written as itself and the encoder stores it as the exact
 * BSON decimal128 (MOR-122); with the flag off it is written as a double, the form installations
 * have always stored. The read path accepts both whatever the flag says: a {@code BigDecimal}
 * and a decoded {@code Decimal128} come back as a {@code BigDecimal} (a decimal128 negative zero
 * is the number zero; NaN/Infinity has no {@code BigDecimal} counterpart and fails the field read
 * with a named reason), the doubles already on disk keep reading as they were written.
 */
public class BigDecimalMapper implements MorphiumTypeMapper<BigDecimal> {

    private static final Logger log = LoggerFactory.getLogger(BigDecimalMapper.class);

    private final BooleanSupplier useBsonDecimal128;

    /** Default constructor: the lossy double form, the 7.x default. */
    public BigDecimalMapper() {
        this(() -> false);
    }

    /**
     * @param useBsonDecimal128 queried fresh on every {@link #marshall(BigDecimal)} call (not
     *                           cached), so the effective value can change at runtime — via
     *                           {@code ObjectMappingSettings#setUseBsonDecimal128} after this
     *                           mapper has already been constructed and registered.
     */
    public BigDecimalMapper(BooleanSupplier useBsonDecimal128) {
        this.useBsonDecimal128 = useBsonDecimal128;
    }

    @Override
    public Object marshall(BigDecimal o) {
        if (useBsonDecimal128.getAsBoolean()) {
            try {
                // probe: a value decimal128 cannot hold (huge exponent, more than 34 digits)
                // must not make the write fail - BsonEncoder would build the Decimal128 again.
                // The mapper hands back the BigDecimal itself, so the InMemoryDriver keeps a
                // value on the paths that already compare and sort BigDecimal exactly.
                new Decimal128(o);
                return o;
            } catch (RuntimeException e) {
                log.warn("BigDecimal {} cannot be stored as decimal128 ({}), falling back to the lossy double", o, e.getMessage());
                return o.doubleValue();
            }
        }
        return o.doubleValue();
    }

    @Override
    public BigDecimal unmarshall(Object d) {
        if (d instanceof MongoTimestamp ts) {
            d = ts.getValue();
        }

        if (d == null) {
            return null;
        }
        if (d instanceof BigDecimal bd) {
            return bd;
        }
        // A Decimal128 with NaN/Infinity has no BigDecimal representation. The mapper's declared
        // type cannot hold it either, so surface it instead of failing to construct a value the
        // field type rejects (MOR-122).
        if (d instanceof Decimal128 dec) {
            if (dec.isNaN() || dec.isInfinite()) {
                throw new IllegalArgumentException("Decimal128 " + dec + " has no BigDecimal representation");
            }
            try {
                return dec.bigDecimalValue();
            } catch (ArithmeticException e) {
                // decimal128 negative zero (from $mul -1 on a decimal 0, for example) is the
                // number zero; bigDecimalValue() refuses it, so hand back ZERO
                return BigDecimal.ZERO;
            }
        }
        // MongoDB can hand back int32/int64 (Integer/Long) for a field that was written
        // as an integer literal — not just Double. A plain (double) cast on those throws
        // ClassCastException, so go through Number#doubleValue() for any numeric type.
        if (d instanceof Number n) {
            if (n instanceof Double || n instanceof Float) {
                return new BigDecimal(n.doubleValue());    // a double read back has only double precision
            }
            // Integer/Long/BigInteger: exact via the decimal string, never through a double
            return new BigDecimal(n.toString());
        }
        return new BigDecimal(d.toString());
    }

}
