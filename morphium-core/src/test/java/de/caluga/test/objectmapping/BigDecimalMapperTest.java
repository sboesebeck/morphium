package de.caluga.test.objectmapping;

import de.caluga.morphium.objectmapping.BigDecimalMapper;
import org.junit.jupiter.api.Test;
import org.bson.types.Decimal128;

import java.math.BigDecimal;
import java.math.BigInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * MongoDB kann numerische Felder als int32 (Integer) oder int64 (Long) speichern —
 * z.B. wenn ein Update/Migration ein BigDecimal-Feld als Ganzzahl-Literal schreibt
 * ({@code price_gross: 0} statt {@code 0.0}). Die alte {@code unmarshall}-Implementierung
 * machte {@code new BigDecimal((double) d)} und warf dann
 * {@code ClassCastException: Integer cannot be cast to Double}. unmarshall muss jeden
 * {@link Number}-Typ (und ein bereits dekodiertes BigDecimal) tolerieren.
 *
 * <p>MOR-122: mit dem Flag {@code useBsonDecimal128} schreibt der Mapper den exakten
 * decimal128 (nicht den verlustbehafteten double), ohne Flag weiterhin den double — die
 * Form, die 7.x bisher speichert. Die Lese-Seite nimmt beide Formen an, was immer das Flag
 * sagt.
 */
public class BigDecimalMapperTest {

    private final BigDecimalMapper mapper = new BigDecimalMapper();

    @Test
    public void unmarshallToleratesIntegerAndLong() {
        assertEquals(0, new BigDecimal("12").compareTo(mapper.unmarshall(Integer.valueOf(12))));
        assertEquals(0, new BigDecimal("12").compareTo(mapper.unmarshall(Long.valueOf(12L))));
    }

    @Test
    public void unmarshallDouble() {
        assertEquals(0, BigDecimal.valueOf(2.5).compareTo(mapper.unmarshall(Double.valueOf(2.5))));
    }

    @Test
    public void unmarshallBigDecimalPassthrough() {
        BigDecimal bd = new BigDecimal("3.14");
        assertEquals(0, bd.compareTo(mapper.unmarshall(bd)));
    }

    @Test
    public void unmarshallDecimal128AsIs() {
        Decimal128 dec = new Decimal128(new BigDecimal("3.14"));
        assertEquals(0, new BigDecimal("3.14").compareTo(mapper.unmarshall(dec)));
    }

    @Test
    public void unmarshallDecimal128NanAndInfinityHaveNoBigDecimal() {
        // BsonDecoder hands the Decimal128 back as it is; the mapper's declared type is BigDecimal,
        // which cannot hold NaN/Infinity, so the read fails with a message that names why instead
        // of a ClassCastException at the field.
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(Decimal128.NEGATIVE_NaN));
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(Decimal128.POSITIVE_INFINITY));
    }

    @Test
    public void unmarshallBigIntegerIsExact() {
        BigInteger bi = new BigInteger("123456789012345678901234567890");
        assertEquals(new BigDecimal(bi), mapper.unmarshall(bi));
    }

    @Test
    public void unmarshallFloat() {
        assertEquals(0, BigDecimal.valueOf(2.5).compareTo(mapper.unmarshall(Float.valueOf(2.5f))));
    }

    @Test
    public void marshallWritesTheDoubleFormWhenTheFlagIsOff() {
        assertEquals(12.34d, mapper.marshall(new BigDecimal("12.34")));
    }

    @Test
    public void marshallWritesTheExactDecimal128WhenTheFlagIsOn() {
        BigDecimalMapper withFlag = new BigDecimalMapper(() -> true);
        Decimal128 stored = assertInstanceOf(Decimal128.class, withFlag.marshall(new BigDecimal("12.34")));
        assertEquals(0, new BigDecimal("12.34").compareTo(stored.bigDecimalValue()));
    }

    @Test
    public void marshallFallsBackToDoubleForAValueDecimal128CannotHold() {
        BigDecimalMapper withFlag = new BigDecimalMapper(() -> true);
        BigDecimal tooBigForDecimal128 = new BigDecimal("1E7000");
        assertThrows(NumberFormatException.class, () -> new Decimal128(tooBigForDecimal128),
                "test premise: the constructor refuses the out-of-range value");
        assertEquals(tooBigForDecimal128.doubleValue(), withFlag.marshall(tooBigForDecimal128));
    }

    @Test
    public void unmarshallString() {
        assertEquals(0, new BigDecimal("3.14").compareTo(mapper.unmarshall("3.14")));
    }

    @Test
    public void unmarshallNull() {
        assertNull(mapper.unmarshall(null));
    }
}
