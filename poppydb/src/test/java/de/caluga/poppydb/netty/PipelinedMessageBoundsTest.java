package de.caluga.poppydb.netty;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;

import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;

/**
 * MOR-223: two messages in one heap buffer, which the decoder parses without copying. A first
 * message whose document length reaches into the second is refused, the second is unaffected.
 */
public class PipelinedMessageBoundsTest {

    private static byte[] frame(int requestId, byte[] payload) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(16 + payload.length, out);
        WireProtocolMessage.writeInt(requestId, out);
        WireProtocolMessage.writeInt(0, out);
        WireProtocolMessage.writeInt(OpMsg.OP_CODE, out);
        out.write(payload);
        return out.toByteArray();
    }

    private static byte[] payload(byte[] document) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(0, out);
        out.write(0);
        out.write(document);
        return out.toByteArray();
    }

    @Test
    public void aDocumentReachingIntoTheNextMessageIsRefused() throws Exception {
        // complete up to its end marker, but declaring 30 bytes more than the message holds
        byte[] lying = BsonEncoder.encodeDocument(Doc.of("ping", 1));
        lying[0] += 30;
        ByteArrayOutputStream both = new ByteArrayOutputStream();
        both.write(frame(1, payload(lying)));
        both.write(frame(2, payload(BsonEncoder.encodeDocument(Doc.of("ping", 2, "x", "z".repeat(60))))));
        EmbeddedChannel ch = new EmbeddedChannel(new MongoWireProtocolDecoder());

        try {
            ch.writeInbound(Unpooled.wrappedBuffer(both.toByteArray()));
            OpMsg first = ch.readInbound();
            assertThat(first.getMessageId()).as("only the second message is decoded").isEqualTo(2);
            assertThat(first.getFirstDoc().get("ping")).isEqualTo(2);
            assertThat((Object) ch.readInbound()).isNull();
            OpMsg refusal = ch.readOutbound();
            assertThat(refusal.getResponseTo()).isEqualTo(1);
            assertThat(refusal.getFirstDoc().get("codeName")).isEqualTo("InvalidBSON");
        } finally {
            ch.finishAndReleaseAll();
        }
    }
}
