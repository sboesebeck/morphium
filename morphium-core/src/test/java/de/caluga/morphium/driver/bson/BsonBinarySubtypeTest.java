package de.caluga.morphium.driver.bson;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.bson.types.Binary;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.driver.Doc;

/** GH-626: the subtype of a BSON binary survives decoding and encoding. */
@Tag("core")
public class BsonBinarySubtypeTest {

    /** for subtype 2 the inner length is part of the data */
    private static byte[] data(int subtype) {
        return subtype == 2 ? new byte[] {3, 0, 0, 0, 1, 2, 3} : new byte[] {0x27, 0, 0, 0, (byte) 0x80, 0x3f};
    }

    @Test
    public void theVectorOfTheIssueIsWrittenBackAsItWas() throws Exception {
        byte[] before = HexFormat.of().parseHex("13000000057600060000000927000000803f00");

        Map<String, Object> doc = BsonDecoder.decodeDocument(before);

        assertThat(doc.get("v")).isEqualTo(new Binary((byte) 9, new byte[] {0x27, 0, 0, 0, (byte) 0x80, 0x3f}));
        assertThat(BsonEncoder.encodeDocument(doc)).isEqualTo(before);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 5, 6, 7, 8, 9, 0x80, 0xFF})
    public void aSubtypeSurvivesARoundTripAlsoNestedAndInArrays(int subtype) throws Exception {
        Binary value = new Binary((byte) subtype, data(subtype));
        byte[] bytes = BsonEncoder.encodeDocument(Doc.of("v", value, "doc", Doc.of("v", value), "list", List.of(value, List.of(value))));

        Map<String, Object> read = BsonDecoder.decodeDocument(bytes);

        assertThat(read.get("v")).isEqualTo(value);
        assertThat((Map<String, Object>) read.get("doc")).containsEntry("v", value);
        assertThat((List<Object>) read.get("list")).containsExactly(value, List.of(value));
        assertThat(BsonEncoder.encodeDocument(read)).isEqualTo(bytes);
    }

    @Test
    public void theGenericSubtypeStaysAByteArray() throws Exception {
        byte[] plain = BsonEncoder.encodeDocument(Doc.of("v", new byte[] {1, 2}));

        assertThat(BsonEncoder.encodeDocument(Doc.of("v", new Binary(new byte[] {1, 2})))).isEqualTo(plain);
        assertThat(BsonDecoder.decodeDocument(plain).get("v")).isEqualTo(new byte[] {1, 2});
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    public void aUuidSubtypeOfSixteenBytesIsAUuid(int subtype) throws Exception {
        byte[] bytes = BsonEncoder.encodeDocument(Doc.of("v", new Binary((byte) subtype, new byte[16]), "after", 1));

        assertThat(BsonDecoder.decodeDocument(bytes).get("v")).isEqualTo(new UUID(0, 0));
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    public void aUuidSubtypeOfAnotherLengthIsNotReadBeyondItsValue(int subtype) throws Exception {
        for (int length : new int[] {0, 4, 15, 17}) {
            Binary value = new Binary((byte) subtype, new byte[length]);
            byte[] bytes = BsonEncoder.encodeDocument(Doc.of("v", value, "after", "the next field of the document"));

            Map<String, Object> read = BsonDecoder.decodeDocument(bytes);

            assertThat(read.get("v")).isEqualTo(value);
            assertThat(read.get("after")).isEqualTo("the next field of the document");
            assertThat(BsonEncoder.encodeDocument(read)).isEqualTo(bytes);
        }
    }
}
