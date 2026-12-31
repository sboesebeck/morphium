package de.caluga.morphium.driver.wireprotocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonEncoder;

/**
 * MOR-153/MOR-223: a parser reads its own message only, also when the array holds more (the
 * PoppyDB decoder hands over its receive buffer), and OpQuery writes what it reads.
 */
@Tag("core")
public class MessageBoundsTest {

    private static byte[] concat(byte[]... parts) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        for (byte[] part : parts) {
            out.write(part);
        }

        return out.toByteArray();
    }

    private static byte[] int32(int value) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(value, out);
        return out.toByteArray();
    }

    /** parses the first {@code length} bytes of {@code buffer} as the payload of one message */
    private static void parse(WireProtocolMessage message, byte[] buffer, int length) throws Exception {
        message.setSize(16 + length);
        message.parsePayload(buffer, 0);
    }

    private static void assertRefused(WireProtocolMessage message, byte[] payload) throws Exception {
        // what follows in the buffer would complete the message if the parser ran on into it
        byte[] buffer = concat(payload, new byte[64], BsonEncoder.encodeDocument(Doc.of("next", 1)));
        assertThatThrownBy(() -> parse(message, buffer, payload.length)).isInstanceOf(Exception.class)
                .hasMessageContaining("end of the message");
    }

    @Test
    public void anOpMsgDocumentReachingBeyondItsMessageIsRefused() throws Exception {
        byte[] doc = BsonEncoder.encodeDocument(Doc.of("ping", 1, "x", "y".repeat(40)));
        assertRefused(new OpMsg(), concat(int32(0), new byte[] {0}, Arrays.copyOf(doc, doc.length - 20)));
    }

    @Test
    public void anOpMsgSequenceReachingBeyondItsMessageIsRefused() throws Exception {
        byte[] doc = BsonEncoder.encodeDocument(Doc.of("_id", 1, "x", "y".repeat(40)));
        byte[] section = concat("documents".getBytes(), new byte[] {0}, doc);
        assertRefused(new OpMsg(), concat(int32(0), new byte[] {1}, int32(section.length + 4),
                Arrays.copyOf(section, section.length - 20)));
    }

    @Test
    public void anOpMsgSequenceDocumentReachingBeyondItsSectionIsRefused() throws Exception {
        byte[] doc = BsonEncoder.encodeDocument(Doc.of("_id", 1, "x", "y".repeat(40)));
        byte[] section = concat("documents".getBytes(), new byte[] {0}, doc);
        assertRefused(new OpMsg(), concat(int32(0), new byte[] {1}, int32(section.length + 4 - 20), section));
    }

    @Test
    public void anOpMsgSequenceNameWithoutEndIsRefused() throws Exception {
        assertRefused(new OpMsg(), concat(int32(0), new byte[] {1}, int32(8), "docu".getBytes()));
    }

    @Test
    public void anOpQueryNameWithoutEndIsRefused() throws Exception {
        assertRefused(new OpQuery(), concat(int32(0), "admin.$cmd".getBytes()));
    }

    @Test
    public void anOpQueryDocumentReachingBeyondItsMessageIsRefused() throws Exception {
        byte[] doc = BsonEncoder.encodeDocument(Doc.of("isMaster", 1, "x", "y".repeat(40)));
        assertRefused(new OpQuery(), concat(int32(0), "admin.$cmd".getBytes(), new byte[] {0}, int32(0), int32(-1),
                Arrays.copyOf(doc, doc.length - 20)));
    }

    @Test
    public void opQueryWritesWhatItReads() throws Exception {
        OpQuery query = new OpQuery();
        query.setMessageId(7);
        query.setDb("admin");
        query.setColl("$cmd");
        query.setSkip(3);
        query.setLimit(-1);
        query.setDoc(Doc.of("isMaster", 1));
        byte[] written = query.getPayload();

        OpQuery read = new OpQuery();
        parse(read, written, written.length);
        assertThat(read.getColl()).isEqualTo("admin.$cmd");
        assertThat(read.getSkip()).isEqualTo(3);
        assertThat(read.getLimit()).isEqualTo(-1);
        assertThat(read.getDoc()).containsEntry("isMaster", 1);
        assertThat(read.getPayload()).isEqualTo(written);

        // with a returnFieldSelector behind the query
        byte[] withSelector = concat(written, BsonEncoder.encodeDocument(Doc.of("_id", 1)));
        OpQuery selecting = new OpQuery();
        parse(selecting, withSelector, withSelector.length);
        assertThat(selecting.getPayload()).isEqualTo(withSelector);
    }
}
