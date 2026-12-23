package de.caluga.poppydb.netty;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage.OpCode;

import java.util.List;

/**
 * Netty decoder for MongoDB wire protocol messages.
 * Converts ByteBuf to WireProtocolMessage objects.
 *
 * Wire protocol format:
 * - 4 bytes: message length (including header)
 * - 4 bytes: request ID
 * - 4 bytes: response to
 * - 4 bytes: opcode
 * - N bytes: payload (length - 16)
 */
public class MongoWireProtocolDecoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(MongoWireProtocolDecoder.class);
    private static final int HEADER_SIZE = 16;
    private static final int MAX_MESSAGE_SIZE = 48 * 1024 * 1024; // 48MB max message
    private boolean aborted;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        if (aborted) {
            in.skipBytes(in.readableBytes());
            return;
        }
        // Need at least the header to determine message size
        if (in.readableBytes() < HEADER_SIZE) {
            return;
        }

        // Mark the current position in case we need to reset
        in.markReaderIndex();

        // Read message size (first 4 bytes, little-endian)
        int messageSize = in.readIntLE();

        // Validate message size
        if (messageSize < HEADER_SIZE || messageSize > MAX_MESSAGE_SIZE) {
            log.error("Invalid message size: {} — closing connection (stream is corrupted)", messageSize);
            // Stream is corrupted beyond recovery — we don't know where the next message starts
            abandon(ctx, in);
            return;
        }

        // Check if we have the full message
        // We already read 4 bytes (size), so we need messageSize - 4 more bytes
        if (in.readableBytes() < messageSize - 4) {
            // Reset to beginning and wait for more data
            in.resetReaderIndex();
            return;
        }

        // Read header fields
        int requestId = in.readIntLE();
        int responseTo = in.readIntLE();
        int opCode = in.readIntLE();

        // Read payload (always consume the bytes to keep the stream in sync)
        int payloadSize = messageSize - HEADER_SIZE;

        // Zero-copy fast-path: if the ByteBuf is backed by a heap array, we can pass
        // the backing array + offset directly to parsePayload() and avoid allocating
        // a temporary byte[]. For direct/pooled buffers we fall back to the copy path.
        byte[] payload;
        int payloadOffset;
        // Not for OP_COMPRESSED: its parser needs an array that holds nothing but the payload.
        if (in.hasArray() && opCode != OpCode.OP_COMPRESSED.opCode) {
            payload = in.array();
            payloadOffset = in.arrayOffset() + in.readerIndex();
            in.skipBytes(payloadSize);
        } else {
            payload = new byte[payloadSize];
            in.readBytes(payload);
            payloadOffset = 0;
        }

        // Find the opcode handler
        OpCode code = OpCode.findByCode(opCode);
        if (code == null) {
            // #209: no class for this opcode - one of the legacy opcodes removed with MongoDB 6.0
            // (OP_UPDATE, OP_INSERT, OP_GET_MORE, OP_DELETE, OP_KILL_CURSORS) or a number that
            // never existed. The bytes are consumed above, so the stream stays in sync and the
            // connection stays open. But DO answer: skipping in silence leaves a client that
            // expects a reply waiting forever.
            if (OpCode.removedLegacyName(opCode) != null) {
                log.warn("Unsupported legacy opcode {} ({}) (requestId={}, size={}) - rejecting",
                        opCode, OpCode.removedLegacyName(opCode), requestId, messageSize);
            } else {
                log.error("Unknown opcode: {} (requestId={}, size={}) - rejecting", opCode, requestId, messageSize);
            }

            de.caluga.morphium.driver.wireprotocol.OpMsg err = new de.caluga.morphium.driver.wireprotocol.OpMsg();
            err.setMessageId(requestId + 1_000_000);
            err.setResponseTo(requestId);
            err.setFirstDoc(unsupportedOpcodeError(opCode));
            // through the channel, not ctx: the encoder sits behind this decoder in the pipeline,
            // and a write that starts at this context would never pass it
            ctx.channel().writeAndFlush(err);
            return;
        }

        // Create message instance
        try {
            WireProtocolMessage message = code.handler.getDeclaredConstructor().newInstance();
            message.setSize(messageSize);
            message.setMessageId(requestId);
            message.setResponseTo(responseTo);
            if (message instanceof de.caluga.morphium.driver.wireprotocol.OpCompressed compressed) {
                // unpacked before the login check, so the limit has to hold for the unpacked size too
                compressed.setMaxUncompressedSize(MAX_MESSAGE_SIZE);
            }
            message.parsePayload(payload, payloadOffset);

            log.debug("Decoded {} message, id={}, size={}", code.name(), requestId, messageSize);
            out.add(message);
        } catch (de.caluga.morphium.driver.wireprotocol.OpMsgChecksumException e) {
            // #504: a CRC-32C mismatch means the sender and we disagree about bytes that are
            // already on the wire - the stream cannot be trusted, and per the OP_MSG spec the
            // connection must be abandoned without answering (SERVER-28964: mongod closes,
            // it does not reply with an error). An error reply would itself be a message
            // built on an untrusted stream.
            log.error("OP_MSG checksum mismatch (requestId={}, size={}): {} — closing connection",
                    requestId, messageSize, e.getMessage());
            // bytes still buffered behind the corrupt message belong to the same untrusted
            // stream - do not decode them (the close is not immediate enough to stop the loop)
            abandon(ctx, in);
        } catch (Exception e) {
            log.error("Failed to parse {} message (requestId={}, size={}): {} — rejecting",
                    code.name(), requestId, messageSize, e.getMessage());
            // Bytes already consumed, stream stays in sync — don't close the connection.
            // But DO answer: silently skipping leaves the client waiting for a reply that
            // never comes (observed as mongosh/mongorestore hanging forever on a document
            // the BSON decoder could not parse).
            if (code == WireProtocolMessage.OpCode.OP_MSG) {
                de.caluga.morphium.driver.wireprotocol.OpMsg err = new de.caluga.morphium.driver.wireprotocol.OpMsg();
                err.setMessageId(requestId + 1_000_000);
                err.setResponseTo(requestId);
                err.setFirstDoc(de.caluga.morphium.driver.Doc.of(
                        "ok", 0.0, "errmsg", "message could not be parsed: " + e.getMessage(),
                        "code", 22, "codeName", "InvalidBSON"));
                ctx.writeAndFlush(err);
            }
        }
    }

    /**
     * The error document for a message whose opcode has no class: the answer to the message
     * itself here, and to such an opcode wrapped in OP_COMPRESSED in the command handler.
     */
    static java.util.Map<String, Object> unsupportedOpcodeError(int opCode) {
        String legacy = OpCode.removedLegacyName(opCode);
        String errmsg = legacy != null
            ? "Unsupported opcode " + opCode + ": " + legacy + " is no longer supported. The client driver may require an upgrade."
            : "Unsupported opcode " + opCode;
        return de.caluga.morphium.driver.Doc.of("ok", 0.0, "errmsg", errmsg, "code", 115, "codeName", "CommandNotSupported");
    }

    private void abandon(ChannelHandlerContext ctx, ByteBuf in) {
        aborted = true;
        in.skipBytes(in.readableBytes());
        ctx.close();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        // #331: routine client disconnects at DEBUG, real errors at ERROR
        NettyChannelLogging.logChannelException(log, "Decoder", ctx, cause);
        // Only close on fatal I/O errors, not on parse errors
        if (cause instanceof java.io.IOException) {
            ctx.close();
        }
    }
}
