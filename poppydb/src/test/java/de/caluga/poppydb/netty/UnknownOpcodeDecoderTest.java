package de.caluga.poppydb.netty;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.OpQuery;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * #209: an opcode the decoder has no class for (the removed legacy opcodes OP_UPDATE, OP_INSERT,
 * OP_GET_MORE, OP_DELETE, OP_KILL_CURSORS, and anything else) is answered with an error document
 * instead of being skipped in silence, and the connection stays usable: the frame was consumed
 * completely, so the stream is still in sync.
 */
public class UnknownOpcodeDecoderTest {

    private static ByteBuf frame(int opCode, int requestId, int bodyLength) {
        ByteBuf buf = Unpooled.buffer();
        buf.writeIntLE(16 + bodyLength).writeIntLE(requestId).writeIntLE(0).writeIntLE(opCode);
        buf.writeBytes(new byte[bodyLength]);
        return buf;
    }

    private static ByteBuf hello(int requestId) throws Exception {
        OpMsg op = new OpMsg();
        op.setMessageId(requestId);
        op.setFlags(0);
        op.setFirstDoc(Doc.of("hello", 1, "$db", "admin"));
        return Unpooled.wrappedBuffer(op.bytes());
    }

    /**
     * An OP_QUERY as a client puts it on the wire: flags, full collection name, skip, limit, query.
     * Built by hand on purpose: this pins what the server accepts from a foreign client.
     */
    private static byte[] opQuery(int requestId, String fullCollectionName, Doc query) throws Exception {
        ByteBuf buf = Unpooled.buffer();
        byte[] name = fullCollectionName.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] doc = de.caluga.morphium.driver.bson.BsonEncoder.encodeDocument(query);
        buf.writeIntLE(16 + 4 + name.length + 1 + 8 + doc.length).writeIntLE(requestId).writeIntLE(0).writeIntLE(2004);
        buf.writeIntLE(0).writeBytes(name).writeByte(0).writeIntLE(0).writeIntLE(-1).writeBytes(doc);
        byte[] bytes = new byte[buf.readableBytes()];
        buf.readBytes(bytes);
        buf.release();
        return bytes;
    }

    @ParameterizedTest
    @ValueSource(ints = {2001, 2002, 2005, 2006, 2007, 9999})
    public void anUnknownOpcodeIsAnsweredAndTheConnectionStaysInSync(int opCode) throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel(new MongoWireProtocolDecoder());

        ch.writeInbound(frame(opCode, 4711, 40));

        assertThat((Object) ch.readInbound()).as("nothing is handed to the command handler").isNull();
        Object answer = ch.readOutbound();
        assertThat(answer).as("the client must not wait for an answer that never comes").isInstanceOf(OpMsg.class);
        OpMsg err = (OpMsg) answer;
        assertThat(err.getResponseTo()).isEqualTo(4711);
        Map<String, Object> doc = err.getFirstDoc();
        assertThat(doc.get("ok")).isEqualTo(0.0);
        assertThat((String) doc.get("errmsg")).contains("opcode " + opCode);
        assertThat(doc.get("code")).isEqualTo(115);
        assertThat(doc.get("codeName")).isEqualTo("CommandNotSupported");
        assertThat((Object) ch.readOutbound()).as("one answer").isNull();
        assertThat(ch.isOpen()).as("the frame was consumed, the stream is in sync").isTrue();

        // the next message on the same connection is decoded as usual
        ch.writeInbound(hello(4712));
        Object next = ch.readInbound();
        assertThat(next).isInstanceOf(OpMsg.class);
        assertThat(((OpMsg) next).getMessageId()).isEqualTo(4712);
        ch.finishAndReleaseAll();
    }

    @Test
    public void theAnswerForARemovedLegacyOpcodeNamesIt() {
        EmbeddedChannel ch = new EmbeddedChannel(new MongoWireProtocolDecoder());

        ch.writeInbound(frame(2002, 1, 40));

        OpMsg err = ch.readOutbound();
        assertThat(err).isNotNull();
        assertThat((String) err.getFirstDoc().get("errmsg")).contains("OP_INSERT").contains("no longer supported");
        ch.finishAndReleaseAll();
    }

    /** An unknown opcode in the same read as a following message does not swallow that message. */
    @Test
    public void aMessageBehindAnUnknownOpcodeInTheSameBufferIsDecoded() throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel(new MongoWireProtocolDecoder());
        ByteBuf both = Unpooled.buffer();
        both.writeBytes(frame(2006, 10, 24));
        both.writeBytes(hello(11));

        ch.writeInbound(both);

        Object next = ch.readInbound();
        assertThat(next).isInstanceOf(OpMsg.class);
        assertThat(((OpMsg) next).getMessageId()).isEqualTo(11);
        assertThat(((OpMsg) ch.readOutbound()).getResponseTo()).isEqualTo(10);
        ch.finishAndReleaseAll();
    }

    /** OP_QUERY stays: PoppyDB answers the legacy isMaster handshake with it. */
    @Test
    public void opQueryIsStillDecoded() throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel(new MongoWireProtocolDecoder());

        ch.writeInbound(Unpooled.wrappedBuffer(opQuery(100, "admin.$cmd", Doc.of("isMaster", 1))));

        Object decoded = ch.readInbound();
        assertThat(decoded).isInstanceOf(OpQuery.class);
        assertThat(((OpQuery) decoded).getDoc()).containsKey("isMaster");
        assertThat((Object) ch.readOutbound()).isNull();
        ch.finishAndReleaseAll();
    }
}
