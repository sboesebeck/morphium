package de.caluga.morphium.driver.bson;

import java.io.ByteArrayOutputStream;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.IntUnaryOperator;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The decoder recurses once per embedded document or array, so a server needs a limit. The root document has
 * depth 0; "n levels" below means n containers nested below the root.
 */
@Tag("core")
public class BsonDecoderNestingTest {

    private static final byte[] EMPTY = {5, 0, 0, 0, 0};
    // {a: int32 1}
    private static final byte[] SCALAR = {12, 0, 0, 0, 0x10, 'a', 0, 1, 0, 0, 0, 0};

    private static final IntUnaryOperator DOCUMENTS = i -> 0x03;
    private static final IntUnaryOperator ARRAYS = i -> 0x04;
    private static final IntUnaryOperator MIXED = i -> i % 2 == 0 ? 0x03 : 0x04;

    /** Built without recursion and without the encoder, so that any number of levels can be written. */
    private static byte[] nested(int levels, IntUnaryOperator type, byte[] innermost) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        for (int i = 0; i < levels; i++) {
            WireProtocolMessage.writeInt(innermost.length + 8 * (levels - i), out);
            out.write(type.applyAsInt(i));
            out.write('0');
            out.write(0);
        }

        out.write(innermost);
        out.write(new byte[levels]);
        return out.toByteArray();
    }

    /** A document whose only element is a javascript with scope. */
    private static byte[] codeWithScope(byte[] scope) throws Exception {
        ByteArrayOutputStream value = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(4 + 4 + 2 + scope.length, value);
        WireProtocolMessage.writeInt(2, value);
        value.write(new byte[] {'f', 0});
        value.write(scope);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(4 + 3 + value.size() + 1, out);
        out.write(new byte[] {0x0f, '0', 0});
        out.write(value.toByteArray());
        out.write(0);
        return out.toByteArray();
    }

    private static Map<String, Object> decode(byte[] bson, int limit) throws Exception {
        Map<String, Object> ret = new LinkedHashMap<>();
        assertThat(BsonDecoder.decodeDocumentIn(ret, bson, 0, limit)).isEqualTo(bson.length);
        return ret;
    }

    private static void assertRefused(byte[] bson, int limit) {
        assertThatThrownBy(() -> BsonDecoder.decodeDocumentIn(new LinkedHashMap<>(), bson, 0, limit))
            .isInstanceOf(BsonNestingException.class)
            .hasMessage("BSONObj exceeds maximum nested object depth: " + limit);
    }

    @Test
    public void theGivenLimitIsExact() throws Exception {
        for (IntUnaryOperator type : new IntUnaryOperator[] {DOCUMENTS, ARRAYS, MIXED}) {
            for (byte[] innermost : new byte[][] {EMPTY, SCALAR}) {
                assertThat(decode(nested(200, type, innermost), 200)).containsKey("0");
                assertRefused(nested(201, type, innermost), 200);
            }
        }
    }

    /** A client or a replica has to read what a server holds, also documents from before the limit for requests. */
    @Test
    public void withoutALimitDeepDocumentsAreRead() throws Exception {
        byte[] bson = nested(1500, MIXED, SCALAR);

        assertThat(BsonDecoder.decodeDocument(bson)).containsKey("0");
        assertThat(BsonDecoder.decodeDocumentKeepingTimestamps(bson)).containsKey("0");
        assertThat(BsonDecoder.decodeDocumentIn(new LinkedHashMap<>(), bson, 0)).isEqualTo(bson.length);
    }

    @Test
    public void codeWithScopeCountsTwo() throws Exception {
        assertThat(decode(codeWithScope(EMPTY), 2)).containsKey("0");
        assertRefused(codeWithScope(EMPTY), 1);
        // inside of 198 documents it reaches depth 200
        assertThat(decode(nested(198, DOCUMENTS, codeWithScope(EMPTY)), 200)).containsKey("0");
        assertRefused(nested(199, DOCUMENTS, codeWithScope(EMPTY)), 200);
        // and the content of the scope counts from depth 2
        assertThat(decode(codeWithScope(nested(198, DOCUMENTS, EMPTY)), 200)).containsKey("0");
        assertRefused(codeWithScope(nested(199, DOCUMENTS, EMPTY)), 200);
    }

    @Test
    public void aVeryDeepDocumentIsRefusedBeforeTheStackOverflows() throws Exception {
        byte[] bson = nested(100_000, MIXED, EMPTY);
        assertRefused(bson, 200);
    }
}
