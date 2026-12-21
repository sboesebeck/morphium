package de.caluga.test.morphium.driver;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.*;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("core")
public class OpTests {

    @Test
    public void TestOpCompressed() {
        OpCompressed c = new OpCompressed();
    }

    @Test
    public void TestOpGetMore() throws Exception {
        OpGetMore op = new OpGetMore();
        op.setMessageId(123);
        op.setResponseTo(222);
        op.setCursorId(12345);
        op.setNumberToReturn(1);
        op.setFullCollectionName("test.collection");

        byte[] data = op.bytes();
        assertThat(data.length).isGreaterThan(0);

        OpGetMore op2 = (OpGetMore) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertEquals(op.getCursorId(), op2.getCursorId());
        assertEquals(op.getFullCollectionName(), op2.getFullCollectionName());
        assertEquals(op.getResponseTo(), op2.getResponseTo());
        assertEquals(op.getMessageId(), op2.getMessageId());
    }


    @Test
    public void TestOpInsert() throws Exception {
        OpInsert op = new OpInsert();
        op.setFullConnectionName("test.collection");
        op.setFlags(OpInsert.CONTINUE_ON_ERROR_FLAG);
        op.setMessageId(42);
        op.setResponseTo(12345);
        op.addDocument(Doc.of("test", (Object) "value").add("test2", 123));
        op.addDocument(Doc.of("test", (Object) "value2").add("test2", 124));


        byte[] data = op.bytes();
        assertThat(data).isNotEmpty();

        OpInsert parsed = (OpInsert) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertThat(parsed.getDocuments()).hasSize(2);
        assertEquals(op.getFlags(), parsed.getFlags());
        assertEquals(op.getMessageId(), parsed.getMessageId());
        assertEquals(op.getResponseTo(), parsed.getResponseTo());
        assertThat(parsed.getDocuments().get(0)).containsKey("test");
        assertThat(parsed.getDocuments().get(1)).containsKey("test");
        assertEquals("value2", parsed.getDocuments().get(1).get("test"));

    }


    @Test
    public void TestOpDelete() throws Exception {
        OpDelete op = new OpDelete();
        op.setFullCollectionName("test.collection");
        op.setFlags(OpInsert.CONTINUE_ON_ERROR_FLAG);
        op.setMessageId(42);
        op.setResponseTo(12345);
        op.setSelector(Doc.of("test", (Object) "value").add("test2", 123));

        byte[] data = op.bytes();
        assertThat(data).isNotEmpty();

        OpDelete parsed = (OpDelete) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertEquals(op.getFlags(), parsed.getFlags());
        assertEquals(op.getMessageId(), parsed.getMessageId());
        assertEquals(op.getResponseTo(), parsed.getResponseTo());
        assertThat(parsed.getSelector()).containsKey("test");
        assertThat(parsed.getSelector()).containsKey("test2");

    }

    @Test
    public void TestOpKillCursors() throws Exception {
        OpKillCursors op = new OpKillCursors();
        op.setMessageId(42);
        op.setResponseTo(12345);
        op.addCursorId(42L);
        op.addCursorId(123L);
        op.addCursorId(System.currentTimeMillis());

        byte[] data = op.bytes();
        assertThat(data).isNotEmpty();

        OpKillCursors parsed = (OpKillCursors) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertEquals(op.getMessageId(), parsed.getMessageId());
        assertEquals(op.getResponseTo(), parsed.getResponseTo());
        assertEquals(op.getCursorIds().size(), parsed.getCursorIds().size());
        assertEquals(op.getCursorIds(), parsed.getCursorIds());

    }

    @Test
    public void TestOpReply() throws Exception {
        OpReply op = new OpReply();
        op.setMessageId(42);
        op.setResponseTo(12345);
        op.setCursorId(12345);
        op.setFlags(OpReply.AWAIT_CAPABLE_FLAG | OpReply.QUERY_FAILURE_FLAG);
        op.addDocument(Doc.of("test", (Object) 123).add("value", "val"));
        op.addDocument(Doc.of("test", (Object) 42).add("value", "val2"));
        op.setNumReturned(2);
        op.setStartFrom(123);

        byte[] data = op.bytes();
        assertThat(data).isNotEmpty();

        OpReply parsed = (OpReply) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertEquals(op.getMessageId(), parsed.getMessageId());
        assertEquals(op.getResponseTo(), parsed.getResponseTo());
        assertEquals(op.getCursorId(), parsed.getCursorId());
        assertEquals(op.getFlags(), parsed.getFlags());
        assertEquals(op.getDocuments().size(), parsed.getDocuments().size());
        assertEquals(op.getNumReturned(), parsed.getNumReturned());
        assertEquals(parsed.getDocuments().get(0).get("test"), parsed.getDocuments().get(0).get("test"));

    }


    @Test
    public void TestOpUpdate() throws Exception {
        OpUpdate op = new OpUpdate();
        op.setMessageId(42);
        op.setResponseTo(12345);
        op.setFlags(OpUpdate.UPSERT_FLAG);
        op.setFullCollectionName("testdb.collection");
        op.setSelector(Doc.of("test", 123));
        op.setUpdate(Doc.of("$set", Doc.of("test", 1222)));

        byte[] data = op.bytes();
        assertThat(data).isNotEmpty();

        OpUpdate parsed = (OpUpdate) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertEquals(op.getMessageId(), parsed.getMessageId());
        assertEquals(op.getResponseTo(), parsed.getResponseTo());
        assertEquals(op.getFlags(), parsed.getFlags());
        assertEquals(op.getUpdate(), parsed.getUpdate());
        assertEquals(op.getSelector(), parsed.getSelector());
        assertEquals(op.getFullCollectionName(), parsed.getFullCollectionName());

    }


    @Test
    public void TestOpMsg() throws Exception {
        OpMsg op = new OpMsg();
        op.setMessageId(42);
        op.setResponseTo(12345);
        op.setFlags(OpMsg.CHECKSUM_PRESENT);
        op.setFirstDoc(Doc.of("$cmd", Doc.of("hello", 1)));
        op.setFirstDoc(Doc.of("$find", Doc.of("test", 42)));


        byte[] data = op.bytes();
        assertThat(data).isNotEmpty();

        OpMsg parsed = (OpMsg) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertEquals(op.getMessageId(), parsed.getMessageId());
        assertEquals(op.getResponseTo(), parsed.getResponseTo());
        assertEquals(op.getFlags(), parsed.getFlags());
        assertThat(parsed.getFirstDoc()).hasSize(op.getFirstDoc().size());

    }

    // #504: the CRC-32C of an OP_MSG covers the whole message - the 16-byte header plus every
    // byte before the trailing 4 - and it is checked for real, not with a Java assert that is
    // off outside tests. A changed byte anywhere in that range must fail the parse; a message
    // whose checksum a reference implementation (mongod, SERVER-28679) wrote must be accepted.

    /**
     * A checksummed message written by this encoder parses. The check no longer uses a Java
     * assert, so it holds with assertions on or off; the -da variant (run manually with
     * {@code -DargLine="-da"}) used to be the only difference between production silently
     * accepting a corrupt message and a test noticing it.
     */
    @Test
    public void checksummedOpMsgParsesWithAssertionsOff() throws Exception {
        OpMsg op = new OpMsg();
        op.setMessageId(7);
        op.setResponseTo(8);
        op.setFlags(OpMsg.CHECKSUM_PRESENT);
        op.setFirstDoc(Doc.of("$cmd", Doc.of("ping", 1), "$db", "admin"));

        byte[] data = op.bytes();

        OpMsg parsed = (OpMsg) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertEquals(7, parsed.getMessageId());
        assertEquals(8, parsed.getResponseTo());
        assertEquals("admin", parsed.getFirstDoc().get("$db"));
    }

    /**
     * A changed byte in the BODY (past the header, before the checksum) fails the parse. Note
     * this passes with a payload-only crc as well - the header test below is the one that
     * pins the covered range; this one pins that the check throws at all.
     */
    @Test
    public void checksumMismatchInTheBodyFailsTheParse() throws Exception {
        OpMsg op = new OpMsg();
        op.setMessageId(7);
        op.setResponseTo(8);
        op.setFlags(OpMsg.CHECKSUM_PRESENT);
        op.setFirstDoc(Doc.of("$cmd", Doc.of("ping", 1), "$db", "admin"));
        byte[] data = op.bytes();

        // flip a byte of the BSON document's CONTENT (inside the body, after the header and
        // the section kind): the sections still parse, only the checksum can notice
        int content = indexOf(data, (byte) 'a');   // first letter of "admin"
        data[content] ^= 0x01;

        OpMsgChecksumException e = assertThrows(OpMsgChecksumException.class,
            () -> WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data)));
        assertThat(e.getMessage()).contains("checksum mismatch");
    }

    private static int indexOf(byte[] data, byte b) {
        for (int i = 16; i < data.length; i++) {
            if (data[i] == b) {
                return i;
            }
        }
        throw new IllegalStateException("byte not found in message");
    }

    /** A changed byte in the HEADER fails the parse - the header is covered, not only the body. */
    @Test
    public void checksumMismatchInTheHeaderFailsTheParse() throws Exception {
        OpMsg op = new OpMsg();
        op.setMessageId(7);
        op.setResponseTo(8);
        op.setFlags(OpMsg.CHECKSUM_PRESENT);
        op.setFirstDoc(Doc.of("$cmd", Doc.of("ping", 1), "$db", "admin"));
        byte[] data = op.bytes();

        // flip a byte of responseTo (bytes 8..11 of the header); the sections still parse,
        // only the checksum can notice - which is the point: without the header in the crc
        // this message would be accepted with a wrong responseTo.
        data[8] ^= 0x01;

        OpMsgChecksumException e = assertThrows(OpMsgChecksumException.class,
            () -> WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data)));
        assertThat(e.getMessage()).contains("checksum mismatch");
    }

    /**
     * Interop: a checksummed message as a reference implementation writes it (crc32c over
     * header+body-minus-checksum, SERVER-28679 / mongowire's framing) is accepted - this pins
     * the covered range against something other than this encoder.
     */
    @Test
    public void checksumFromReferenceImplementationIsAccepted() throws Exception {
        // build the message the way mongod does: header first, crc32c over everything before
        // the trailing 4 bytes, then append the checksum
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        OpMsg op = new OpMsg();
        op.setMessageId(4242);
        op.setResponseTo(0);
        op.setFirstDoc(Doc.of("$cmd", Doc.of("hello", 1), "$db", "admin"));
        byte[] payload = op.getPayload();   // no checksum flag: flags+sections only

        // set checksumPresent in the payload's flags (the encoder only appends a checksum of
        // its own when the flag is set - build the message by hand so the covered range is
        // pinned to the spec, not to this encoder)
        payload[0] |= 1;

        int messageLength = payload.length + 16 + 4;
        WireProtocolMessage.writeInt(messageLength, out);
        WireProtocolMessage.writeInt(4242, out);
        WireProtocolMessage.writeInt(0, out);
        WireProtocolMessage.writeInt(OpMsg.OP_CODE, out);
        out.write(payload);

        java.util.zip.CRC32C c = new java.util.zip.CRC32C();
        byte[] headerPlusBody = out.toByteArray();
        c.update(headerPlusBody, 0, headerPlusBody.length);
        WireProtocolMessage.writeInt((int) c.getValue(), out);

        byte[] data = out.toByteArray();

        OpMsg parsed = (OpMsg) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(data));
        assertEquals(4242, parsed.getMessageId());
        assertEquals("admin", parsed.getFirstDoc().get("$db"));
    }


}
