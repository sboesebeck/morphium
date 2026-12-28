package de.caluga.poppydb.netty;

import java.util.Map;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;
import io.netty.util.AttributeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.Compressors;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;

/**
 * Netty encoder for MongoDB wire protocol messages.
 * Converts WireProtocolMessage objects to ByteBuf.
 */
public class MongoWireProtocolEncoder extends MessageToByteEncoder<WireProtocolMessage> {

    private static final Logger log = LoggerFactory.getLogger(MongoWireProtocolEncoder.class);

    /**
     * The requests of a channel whose reply is compressed, request id to compressor id (#503). The command handler puts them there: a reply
     * is compressed only for a request that came compressed with the compressor this server offers. Every other reply goes as it is.
     */
    static final AttributeKey<Map<Integer, Integer>> COMPRESSED_REPLIES = AttributeKey.valueOf("poppydb.compressedReplies");

    /** the answer for a document that is nested too deeply to be walked, written by an older version or applied by replication */
    static Map<String, Object> documentTooDeepError() {
        return Doc.of("ok", 0.0, "errmsg", "cannot convert document to BSON because it is nested too deeply", "code", 15, "codeName", "Overflow");
    }

    static boolean causedByStackOverflow(Throwable t) {
        for (Throwable current = t; current != null; current = current.getCause()) {
            if (current instanceof StackOverflowError) {
                return true;
            }
        }

        return false;
    }

    @Override
    protected void encode(ChannelHandlerContext ctx, WireProtocolMessage msg, ByteBuf out) throws Exception {
        Map<Integer, Integer> compressedReplies = ctx.channel().attr(COMPRESSED_REPLIES).get();
        Integer compressor = compressedReplies == null ? null : compressedReplies.remove(msg.getResponseTo());

        try {
            write(msg, compressor, out);
        } catch (StackOverflowError e) {
            // without an answer the client waits until its timeout
            if (!(msg instanceof OpMsg reply)) {
                throw e;
            }

            log.warn("Reply to request {} replaced by an error: StackOverflowError while encoding it", msg.getResponseTo());
            OpMsg error = new OpMsg();
            error.setMessageId(reply.getMessageId());
            error.setResponseTo(reply.getResponseTo());
            error.setFirstDoc(documentTooDeepError());
            write(error, compressor, out);
        }
    }

    private void write(WireProtocolMessage msg, Integer compressorId, ByteBuf out) throws Exception {
        byte[] bytes = null;

        if (compressorId != null && msg instanceof OpMsg) {
            // Compress the message
            OpCompressed compressed = new OpCompressed();
            compressed.setMessageId(msg.getMessageId());
            compressed.setResponseTo(msg.getResponseTo());
            compressed.setCompressorId(compressorId);
            compressed.setOriginalOpCode(msg.getOpCode());

            // #504: a message wrapped in OP_COMPRESSED must not carry its own OP_MSG checksum
            // (the compressedMessage excludes the MsgHeader, so a header-covering crc32c could
            // not be recomputed by the receiver anyway). Drop the flag before the payload is
            // built; compression already protects the bytes.
            if (msg instanceof OpMsg om && (om.getFlags() & OpMsg.CHECKSUM_PRESENT) != 0) {
                om.setFlags(om.getFlags() & ~OpMsg.CHECKSUM_PRESENT);
            }

            byte[] originalPayload = msg.getPayload();

            // a reader unpacks up to this size only, a larger reply goes as it is
            if (originalPayload.length <= Compressors.MAX_UNCOMPRESSED_SIZE) {
                compressed.setUncompressedSize(originalPayload.length);
                compressed.setCompressedMessage(originalPayload);

                bytes = compressed.bytes();
                log.debug("Encoding compressed message: {} bytes (uncompressed: {})", bytes.length, originalPayload.length);
            }
        }

        if (bytes == null) {
            bytes = msg.bytes();
            log.debug("Encoding message: {} bytes, id={}, responseTo={}",
                    bytes.length, msg.getMessageId(), msg.getResponseTo());
        }

        out.writeBytes(bytes);
    }

    @SuppressWarnings("deprecation")
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        // #331: routine client disconnects at DEBUG, real errors at ERROR
        NettyChannelLogging.logChannelException(log, "Encoder", ctx, cause);
        // Only close on fatal I/O errors — encoding errors for a single message
        // should not kill the entire connection
        if (cause instanceof java.io.IOException) {
            ctx.close();
        }
    }
}
