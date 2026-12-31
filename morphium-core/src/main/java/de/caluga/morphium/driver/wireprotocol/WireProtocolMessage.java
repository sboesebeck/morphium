package de.caluga.morphium.driver.wireprotocol;
/**
 * Created by stephan on 04.11.15.
 */

import java.io.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.bson.BsonDecoder;

@SuppressWarnings("WeakerAccess")
public abstract class WireProtocolMessage {
    private int size;
    private int messageId;
    private int responseTo;
    private int maxBsonDepth = BsonDecoder.UNLIMITED_DEPTH;
    private static Logger log = LoggerFactory.getLogger(WireProtocolMessage.class);
    /** upper bound for the size a header may claim; far above what mongod sends, PoppyDB does not cap its replies by bytes */
    private static final int MAX_INCOMING_MESSAGE_SIZE = 512 * 1024 * 1024;
    /** the body buffer starts no larger than this and grows with the bytes that arrive */
    private static final int INITIAL_BODY_BUFFER = 1024 * 1024;

    public static WireProtocolMessage parseFromStream(InputStream in) throws java.net.SocketException, java.net.SocketTimeoutException {
        byte[] inBuffer = new byte[16];
        int numRead;
        // Bytes of the current message consumed so far. A read timeout with 0 bytes consumed
        // leaves the stream aligned at a message boundary and is safe to retry. A timeout after
        // ANY byte was consumed abandons a half-read message: the next parse would read payload
        // bytes as a header ("Illegal opcode" with ASCII garbage). That connection must die.
        int consumed = 0;

        try {
            if (in == null) {
                return null;
            }

            numRead = in.read(inBuffer, 0, 16);

            if (numRead == -1) {
                return null;
            }
            consumed = numRead;

            while (numRead < 16) {
                int r = in.read(inBuffer, numRead, 16 - numRead);
                if (r == -1) {
                    log.warn("Connection closed while reading header (got {} of 16 bytes)", numRead);
                    return null;
                }
                numRead += r;
                consumed = numRead;
            }

            int size = WireProtocolMessage.readInt(inBuffer, 0);
            int offset = 4;
            int messageId = WireProtocolMessage.readInt(inBuffer, offset);
            offset += 4;
            int responseTo = WireProtocolMessage.readInt(inBuffer, offset);
            offset += 4;
            int opCode = WireProtocolMessage.readInt(inBuffer, offset);
            offset += 4;
            WireProtocolMessage message = null;
            OpCode c = OpCode.findByCode(opCode);

            if (c == null) {
                String legacy = OpCode.removedLegacyName(opCode);

                if (legacy != null) {
                    // #209: a well-known opcode that no supported server or client speaks any more
                    // (removed in MongoDB 6.0). Not a corrupted stream, but nothing this parser
                    // reads either: the body stays unread, the caller has to close the connection.
                    log.error("Illegal opcode {} ({}, a legacy opcode that is no longer supported) - header: size={}, messageId={}, responseTo={}",
                            opCode, legacy, size, messageId, responseTo);
                    throw new MorphiumDriverNetworkException("Illegal opcode " + opCode + " (" + legacy
                            + ", a legacy opcode that is no longer supported; size=" + size + ", msgId=" + messageId
                            + ", responseTo=" + responseTo + ")");
                }

                log.error("Illegal opcode {} — header: size={}, messageId={}, responseTo={}. "
                        + "Stream is likely corrupted (server closed connection or out-of-sync read).",
                        opCode, size, messageId, responseTo);
                throw new MorphiumDriverNetworkException("Illegal opcode " + opCode
                        + " (size=" + size + ", msgId=" + messageId + ", responseTo=" + responseTo + ")");
            }

            message = c.handler.getDeclaredConstructor().newInstance();
            message.setMessageId(messageId);
            message.setSize(size);
            message.setResponseTo(responseTo);

            if (size - 16 <= 0) {
                log.warn("Invalid message size {} (expected > 16), stream likely corrupted", size);
                throw new MorphiumDriverNetworkException("Invalid message size: " + size, null);
            }

            if (size > MAX_INCOMING_MESSAGE_SIZE) {
                log.warn("Invalid message size {} (the limit is {}), stream likely corrupted", size, MAX_INCOMING_MESSAGE_SIZE);
                throw new MorphiumDriverNetworkException("Invalid message size: " + size + " is above the limit of " + MAX_INCOMING_MESSAGE_SIZE, null);
            }

            // the header is only a claim: allocate by it in steps, as the bytes arrive
            int bodySize = size - 16;
            byte buf[] = new byte[Math.min(bodySize, INITIAL_BODY_BUFFER)];
            numRead = 0;

            while (numRead < bodySize) {
                if (numRead == buf.length) {
                    buf = java.util.Arrays.copyOf(buf, (int) Math.min(bodySize, 2L * buf.length));
                }

                int r = in.read(buf, numRead, buf.length - numRead);

                if (r == -1) {
                    log.warn("Connection closed while reading message body (got {} of {} bytes)", numRead, bodySize);
                    return null;
                }

                numRead += r;
                consumed = 16 + numRead;
            }

            try {
                message.parsePayload(buf, 0);
                return message;
            } catch (OpMsgChecksumException e) {
                // #504: a CRC-32C mismatch is a protocol violation the caller has to see as
                // itself - wrapping it in a generic network error would hide that the message
                // was rejected on purpose (the connection must be closed, not retried).
                throw e;
            } catch (Exception e) {
                throw new MorphiumDriverNetworkException("could not read from socket", e);
            }

        } catch (OpMsgChecksumException e) {
            // #504: a checksum mismatch is a protocol violation, not an I/O error - propagate
            // it as itself instead of wrapping it (the outer generic catch would otherwise
            // re-wrap the rethrow from the inner handler).
            throw e;
        } catch (java.net.SocketTimeoutException ste) {
            if (consumed > 0) {
                // Half-read message abandoned - the stream is no longer message-aligned.
                // Surface as a fatal network error so the caller closes the connection
                // instead of retrying the parse or handing the connection back to a pool.
                throw new MorphiumDriverNetworkException("Stream desynchronized: read timeout after "
                        + consumed + " bytes of a partially read message - connection must be closed", ste);
            }
            // Timeout at a message boundary: nothing consumed, stream still aligned - retryable
            throw ste;
        } catch (java.net.SocketException se) {
            throw se;
        } catch (MorphiumDriverNetworkException ne) {
            // Preserve the specific network exception type so callers can retry
            throw ne;
        } catch (Exception e) {
            throw new MorphiumDriverNetworkException("Error reading from stream", e);
        }
    }

    public static String readString(byte[] bytes, int idx) {
        int i = idx;

        while (bytes[i] != 0) {
            i++;
        }

        return new String(bytes, idx, i - idx);
    }

    public static int strLen(byte[] bytes, int idx) {
        int i = idx;

        while (bytes[i] != 0) {
            i++;
        }

        return i - idx + 1;
    }

    /**
     * Index behind the payload of this message: the header size says where it ends. The array may be a receive buffer that
     * holds further messages, so its length is used only for a message whose size was not set.
     */
    protected int payloadEnd(byte[] bytes, int offset) {
        return size > 0 ? Math.min(bytes.length, offset + size - 16) : bytes.length;
    }

    /** Length of the cstring at {@code idx} including its terminator, which has to lie before {@code end}. */
    protected static int boundedStrLen(byte[] bytes, int idx, int end) {
        for (int i = idx; i < end; i++) {
            if (bytes[i] == 0) {
                return i - idx + 1;
            }
        }

        throw new IllegalArgumentException("a cstring is not terminated before the end of the message");
    }

    /** The size that a document or a document sequence at {@code idx} declares has to end before {@code end}. */
    protected static int boundedSize(byte[] bytes, int idx, int end) {
        if (end - idx >= 4) {
            int declared = readInt(bytes, idx);

            if (declared >= 5 && declared <= end - idx) {
                return declared;
            }
        }

        throw new IllegalArgumentException("a document does not fit before the end of the message");
    }

    public static int readInt(byte[] bytes, int idx) {
        return (bytes[idx] & 0xff) | ((bytes[idx + 1] & 0xff) << 8) | ((bytes[idx + 2] & 0xff) << 16) | ((bytes[idx + 3] & 0xff) << 24);
    }

    public static long readLong(byte[] bytes, int idx) {
        return ((long)((bytes[idx] & 0xFF))) | ((long)((bytes[idx + 1] & 0xFF)) << 8) | ((long)(bytes[idx + 2] & 0xFF) << 16) | ((long)(bytes[idx + 3] & 0xFF) << 24)
            | ((long)(bytes[idx + 4] & 0xFF) << 32) | ((long)(bytes[idx + 5] & 0xFF) << 40) | ((long)(bytes[idx + 6] & 0xFF) << 48) | ((long)(bytes[idx + 7] & 0xFF) << 56);
    }

    public static void writeLong(long lng, OutputStream out) throws IOException {
        for (int i = 7; i >= 0; i--) {
            out.write((byte)((lng >> ((7 - i) * 8)) & 0xff));
        }
    }

    /**
     * Nesting limit for the BSON documents of this message (default: none), see {@link BsonDecoder#decodeDocumentIn(java.util.Map, byte[], int, int)}.
     * Has to be set before {@link #parsePayload(byte[], int)}.
     */
    public void setMaxBsonDepth(int maxBsonDepth) {
        this.maxBsonDepth = maxBsonDepth;
    }

    protected int getMaxBsonDepth() {
        return maxBsonDepth;
    }

    public abstract void parsePayload(byte[] bytes, int offset) throws IOException;

    public abstract byte[] getPayload() throws IOException;

    public abstract int getOpCode();

    public final byte[] bytes() throws IOException {
        byte[] payload = getPayload();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeInt(payload.length + 16, out);
        writeInt(messageId, out);
        writeInt(responseTo, out);
        writeInt(getOpCode(), out);
        out.write(payload);
        return out.toByteArray();
    }

    public int getSize() {
        return size;
    }

    public void setSize(int size) {
        this.size = size;
    }

    public int getMessageId() {
        return messageId;
    }

    public void setMessageId(int messageId) {
        this.messageId = messageId;
    }

    public int getResponseTo() {
        return responseTo;
    }

    public void setResponseTo(int responseTo) {
        this.responseTo = responseTo;
    }

    public static void writeInt(int value, OutputStream to) throws IOException {
        to.write(((byte)((value) & 0xff)));
        to.write(((byte)((value >> 8) & 0xff)));
        to.write(((byte)((value >> 16) & 0xff)));
        to.write(((byte)((value >> 24) & 0xff)));
    }

    public void writeString(String n, OutputStream to) throws IOException {
        to.write(n.getBytes("UTF-8"));
        to.write((byte) 0);
    }

    public enum OpCode {
        /** Legacy reply, kept for the server-side legacy handshake only (PoppyDB answers an OP_QUERY isMaster with it). */
        OP_REPLY(1, OpReply.class),
        /** Legacy query, kept for the server-side legacy handshake only (PoppyDB reads the isMaster of old clients). */
        OP_QUERY(2004, OpQuery.class),
        OP_COMPRESSED(2012, OpCompressed.class),
        OP_MSG(2013, OpMsg.class);

        public final int opCode;
        public final Class<? extends WireProtocolMessage> handler;

        OpCode(int opCode, Class<? extends WireProtocolMessage> handler) {
            this.opCode = opCode;
            this.handler = handler;
        }

        public static OpCode findByCode(int c) {
            for (OpCode o : OpCode.values()) {
                if (o.opCode == c) {
                    return o;
                }
            }

            return null;
        }

        /**
         * The name of a legacy opcode that has no class any more (removed in Morphium 7.0, the
         * servers removed these opcodes in MongoDB 6.0), or null for every other number. Only for
         * error messages: such a message is refused like any opcode that never existed.
         */
        public static String removedLegacyName(int c) {
            switch (c) {
                case 2001:
                    return "OP_UPDATE";
                case 2002:
                    return "OP_INSERT";
                case 2005:
                    return "OP_GET_MORE";
                case 2006:
                    return "OP_DELETE";
                case 2007:
                    return "OP_KILL_CURSORS";
                default:
                    return null;
            }
        }

    }


}
