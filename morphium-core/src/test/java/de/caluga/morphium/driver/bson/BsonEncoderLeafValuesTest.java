package de.caluga.morphium.driver.bson;

import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * MOR-162: what {@link BsonEncoder} assumes about leaf values - whether a class alone decides that a value can be encoded, and which name of an enum is written.
 */
@Tag("core")
public class BsonEncoderLeafValuesTest {

    /** 40 significant digits, Decimal128 holds 34 */
    private static final BigDecimal TOO_PRECISE = new BigDecimal("1234567890123456789012345678901234567891");

    private enum Plain {
        ONE
    }

    private enum Renamed {
        ONE;

        @Override
        public String toString() {
            return "first";
        }
    }

    private enum WithBody {
        ONE {
            @Override
            int value() {
                return 1;
            }
        };

        abstract int value();
    }

    @Test
    public void aBigDecimalThatIsTooPreciseDoesNotDecideForTheNextOne() {
        assertThrows(RuntimeException.class, () -> BsonEncoder.requireEncodableValue(TOO_PRECISE));
        assertDoesNotThrow(() -> BsonEncoder.requireEncodableValue(BigDecimal.ONE));
    }

    @Test
    public void aBigDecimalThatFitsDoesNotDecideForTheNextOne() {
        assertDoesNotThrow(() -> BsonEncoder.requireEncodableValue(BigDecimal.TEN));
        assertThrows(RuntimeException.class, () -> BsonEncoder.requireEncodableValue(TOO_PRECISE));
    }

    @Test
    public void theScopeOfOneScriptDoesNotDecideForTheNextOne() {
        MongoJSScript bad = new MongoJSScript("x", Doc.of("v", new Object()));
        assertThrows(RuntimeException.class, () -> BsonEncoder.requireEncodableValue(bad));
        assertDoesNotThrow(() -> BsonEncoder.requireEncodableValue(new MongoJSScript("x", Doc.of("v", 1))));
        assertThrows(RuntimeException.class, () -> BsonEncoder.requireEncodableValue(bad));
    }

    @Test
    public void anEnumIsWrittenWithItsName() {
        Map<String, Object> read = decode(Doc.of("a", Plain.ONE, "b", Renamed.ONE, "c", WithBody.ONE, "list", List.of(Renamed.ONE, WithBody.ONE)));
        assertEquals("ONE", read.get("a"));
        assertEquals("ONE", read.get("b"));
        assertEquals("ONE", read.get("c"));
        assertEquals(List.of("ONE", "ONE"), read.get("list"));
    }

    private static Map<String, Object> decode(Map<String, Object> doc) {
        try {
            return BsonDecoder.decodeDocument(BsonEncoder.encodeDocument(doc));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
