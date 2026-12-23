package de.caluga.morphium.driver.wireprotocol;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.bson.BsonEncoder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * #209: the classes for OP_UPDATE, OP_INSERT, OP_GET_MORE, OP_DELETE and OP_KILL_CURSORS are
 * gone (no supported server speaks them, MongoDB removed them in 6.0). A peer that still sends
 * one of them must get the same typed error as for any other opcode the parser does not know:
 * a {@link MorphiumDriverNetworkException} that names the opcode. The body of that message is
 * not read, so the caller has to close the connection (SingleMongoConnection does that for
 * every MorphiumDriverNetworkException).
 */
@Tag("core")
public class RemovedLegacyOpcodeTest {

    private static void writeInt(int value, ByteArrayOutputStream out) {
        out.write(value & 0xff);
        out.write((value >> 8) & 0xff);
        out.write((value >> 16) & 0xff);
        out.write((value >> 24) & 0xff);
    }

    /** A well-framed message with the given opcode: header plus a body of zero bytes. */
    static byte[] frame(int opCode, int msgId, int bodyLength) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeInt(16 + bodyLength, out);
        writeInt(msgId, out);
        writeInt(0, out);
        writeInt(opCode, out);
        out.write(new byte[bodyLength], 0, bodyLength);
        return out.toByteArray();
    }

    /**
     * An OP_QUERY as a client puts it on the wire: flags, full collection name, skip, limit, query.
     * Built by hand on purpose: these tests pin what the parser accepts from a foreign client.
     */
    static byte[] opQuery(int msgId, String fullCollectionName, Doc query) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeInt(0, body);
        body.write(fullCollectionName.getBytes(StandardCharsets.UTF_8));
        body.write(0);
        writeInt(0, body);
        writeInt(-1, body);
        body.write(BsonEncoder.encodeDocument(query));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeInt(16 + body.size(), out);
        writeInt(msgId, out);
        writeInt(0, out);
        writeInt(2004, out);
        out.write(body.toByteArray());
        return out.toByteArray();
    }

    @ParameterizedTest
    @CsvSource({"2001,OP_UPDATE", "2002,OP_INSERT", "2005,OP_GET_MORE", "2006,OP_DELETE", "2007,OP_KILL_CURSORS"})
    public void aRemovedLegacyOpcodeIsATypedErrorThatNamesIt(int opCode, String name) {
        Throwable t = catchThrowable(() -> WireProtocolMessage.parseFromStream(new ByteArrayInputStream(frame(opCode, 42, 32))));

        assertThat(t).isInstanceOf(MorphiumDriverNetworkException.class);
        assertThat(t.getMessage()).contains("Illegal opcode " + opCode).contains(name).contains("msgId=42");
    }

    @ParameterizedTest
    @CsvSource({"2001,OP_UPDATE", "2002,OP_INSERT", "2005,OP_GET_MORE", "2006,OP_DELETE", "2007,OP_KILL_CURSORS"})
    public void theRegistryDoesNotKnowTheRemovedOpcodes(int opCode, String name) {
        assertThat(WireProtocolMessage.OpCode.findByCode(opCode)).isNull();
        assertThat(WireProtocolMessage.OpCode.removedLegacyName(opCode)).isEqualTo(name);
    }

    @Test
    public void anOpcodeThatNeverExistedIsTheSameTypedError() {
        Throwable t = catchThrowable(() -> WireProtocolMessage.parseFromStream(new ByteArrayInputStream(frame(9999, 7, 32))));

        assertThat(t).isInstanceOf(MorphiumDriverNetworkException.class);
        assertThat(t.getMessage()).contains("Illegal opcode 9999").contains("msgId=7");
        assertThat(WireProtocolMessage.OpCode.removedLegacyName(9999)).isNull();
    }

    /** What stays: OP_REPLY, OP_QUERY (PoppyDB's legacy handshake), OP_COMPRESSED, OP_MSG. */
    @Test
    public void theRegistryHoldsExactlyTheFourRemainingOpcodes() {
        assertThat(WireProtocolMessage.OpCode.values()).extracting(o -> o.opCode).containsExactlyInAnyOrder(1, 2004, 2012, 2013);
        assertThat(WireProtocolMessage.OpCode.removedLegacyName(2004)).isNull();
        assertThat(WireProtocolMessage.OpCode.removedLegacyName(2013)).isNull();
    }

    /** The legacy handshake pair that PoppyDB answers still parses. */
    @Test
    public void opQueryAndOpReplyStillParse() throws Exception {
        WireProtocolMessage parsedQuery = WireProtocolMessage.parseFromStream(new ByteArrayInputStream(opQuery(100, "admin.$cmd", Doc.of("isMaster", 1))));
        assertThat(parsedQuery).isInstanceOf(OpQuery.class);
        assertThat(parsedQuery.getMessageId()).isEqualTo(100);
        assertThat(((OpQuery) parsedQuery).getColl()).isEqualTo("admin.$cmd");
        assertThat(((OpQuery) parsedQuery).getDoc()).containsKey("isMaster");

        OpReply r = new OpReply();
        r.setMessageId(101);
        r.setResponseTo(100);
        r.setNumReturned(1);
        r.setDocuments(List.of(Doc.of("ok", 1.0)));
        WireProtocolMessage parsedReply = WireProtocolMessage.parseFromStream(new ByteArrayInputStream(r.bytes()));
        assertThat(parsedReply).isInstanceOf(OpReply.class);
        assertThat(((OpReply) parsedReply).getDocuments().get(0)).containsEntry("ok", 1.0);
    }
}
