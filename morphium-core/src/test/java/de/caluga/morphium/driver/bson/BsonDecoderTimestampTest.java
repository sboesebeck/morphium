package de.caluga.morphium.driver.bson;

import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** #576: the decoder returns a BSON timestamp (0x11) as {@link MongoTimestamp}, not as a Long. */
@Tag("core")
public class BsonDecoderTimestampTest {

    private static final MongoTimestamp SMALL = new MongoTimestamp(1, 2);
    /** seconds and increment both above 2^31 */
    private static final MongoTimestamp BIG = new MongoTimestamp((int) 3_000_000_000L, (int) 3_500_000_000L);

    @Test
    public void timestampsInDocumentsAndArraysKeepTheirType() throws Exception {
        Doc source = Doc.of("small", SMALL, "big", BIG, "nested", Doc.of("t", BIG), "list", List.of(SMALL, BIG));
        Map<String, Object> back = BsonDecoder.decodeDocument(BsonEncoder.encodeDocument(source));

        assertThat(back.get("small")).isEqualTo(SMALL);
        assertThat(back.get("big")).isEqualTo(BIG);
        assertThat(((Map<?, ?>) back.get("nested")).get("t")).isEqualTo(BIG);
        assertThat((List<Object>) back.get("list")).containsExactly(SMALL, BIG);
    }

    @Test
    public void timestampsInTheScopeOfCodeKeepTheirType() throws Exception {
        // built by hand: BsonEncoder writes the length of code with scope as one byte, so it cannot produce these bytes
        byte[] scope = BsonEncoder.encodeDocument(Doc.of("t", BIG));
        int codeWithScope = 4 + 4 + 2 + scope.length;
        ByteBuffer doc = ByteBuffer.allocate(4 + 1 + 2 + codeWithScope + 1).order(ByteOrder.LITTLE_ENDIAN);
        doc.putInt(doc.capacity()).put((byte) 0x0f).put((byte) 'c').put((byte) 0);
        doc.putInt(codeWithScope).putInt(2).put((byte) 'x').put((byte) 0).put(scope).put((byte) 0);
        Map<String, Object> back = BsonDecoder.decodeDocument(doc.array());

        assertThat(((MongoJSScript) back.get("c")).getContext().get("t")).isEqualTo(BIG);
    }

    @Test
    public void theHalvesAreReadUnsigned() throws Exception {
        MongoTimestamp ts = (MongoTimestamp) BsonDecoder.decodeDocument(BsonEncoder.encodeDocument(Doc.of("t", BIG))).get("t");

        assertThat(ts.getTime() & 0xFFFFFFFFL).isEqualTo(3_000_000_000L);
        assertThat(ts.getInc() & 0xFFFFFFFFL).isEqualTo(3_500_000_000L);
    }

    @Test
    public void aDecodedDocumentEncodesToTheSameBytes() throws Exception {
        byte[] bytes = BsonEncoder.encodeDocument(Doc.of("small", SMALL, "big", BIG, "list", List.of(BIG)));

        assertThat(BsonEncoder.encodeDocument(BsonDecoder.decodeDocument(bytes))).isEqualTo(bytes);
    }
}
