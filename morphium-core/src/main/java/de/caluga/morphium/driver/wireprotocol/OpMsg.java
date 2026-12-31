package de.caluga.morphium.driver.wireprotocol;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonDecoder;
import de.caluga.morphium.driver.bson.BsonEncoder;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.zip.CRC32C;

/**
 * see https://github.com/mongodb/specifications/blob/master/source/message/OP_MSG.rst
 * <p>
 * OP_MSG {
 * MsgHeader header;          // standard message header
 * flagBits;           // message flags
 * Sections[] sections;       // data sections
 * checksum; // optional CRC-32C checksum
 * }
 * struct MsgHeader {
 * int32   messageLength; // total message size, including this
 * int32   requestID;     // identifier for this message
 * int32   responseTo;    // requestID from the original request
 * //   (used in responses from db)
 * int32   opCode;        // request type - see table below for details
 * }
 * </p>
 * <p>
 * section type 0 (BASIC):
 * byte 0;
 * BSON-Document
 * </p>
 * <p>
 * section type 1 (optimized):
 * byte 1;
 * int32 size
 * CString sequence id;  //reference to insert, id is "documents"/ to update id "updates", to delete id is "deletes"
 * BSON-Documents
 * </p>
 * <p>
 * BSON-Document e.g: {insert: "test_coll", $db: "db", documents: [{_id: 1}]}
 * </p>
 */
public class OpMsg extends WireProtocolMessage {
    public static final int OP_CODE = 2013;


    public static final int CHECKSUM_PRESENT = 1;
    public static final int MORE_TO_COME = 2;
    public static final int EXHAUST_ALLOWED = 65536;


    private Map<String, Object> firstDoc;
    private Map<String, List<Map<String, Object>>> documents;

    private int flags;

    public void addDoc(String seqId, Map<String, Object> o) {
        if (documents == null) documents = new LinkedHashMap<>();
        documents.putIfAbsent(seqId, new ArrayList<>());
        documents.get(seqId).add(o);
    }

    public Map<String, Object> getFirstDoc() {
        return firstDoc;
    }

    /** Kind-1 (document sequence) sections by their sequence identifier ("documents",
     *  "updates", "deletes"). Per wire spec each sequence is equivalent to a BSON array
     *  field of that name in the command body. Null if the message had none. */
    public Map<String, List<Map<String, Object>>> getDocuments() {
        return documents;
    }

    public OpMsg setFirstDoc(Map<String, Object> o) {
        firstDoc = o;
        return this;
    }


    public int getFlags() {
        return flags;
    }

    public OpMsg setFlags(int flags) {
        this.flags = flags;
        return this;
    }

    @Override
    public void parsePayload(byte[] bytes, int offset) throws IOException {
        flags = readInt(bytes, offset);
        int idx = offset + 4;
        // Payload end: when the wire-header size is known (setSize before parse), the payload is
        // exactly size-16 bytes from offset. bytes.length is only correct for exact-size arrays —
        // with a zero-copy backing array (PoppyDB's Netty decoder) the buffer can hold further
        // pipelined messages (mongorestore does this), and parsing must not run into them.
        int len = payloadEnd(bytes, offset);
        if ((getFlags() & CHECKSUM_PRESENT) != 0) {
            len -= 4;
        }

        while (idx < len) {
            //reading in sections
            byte section = bytes[idx];
            idx++;
            if (section == 0) {
                boundedSize(bytes, idx, len);
                Doc result = new Doc();
                int l = BsonDecoder.decodeDocumentIn(result, bytes, idx, getMaxBsonDepth());
                firstDoc = result;
                idx += l;
            } else if (section == 1) {
                //size
                //sequence ID
                //Documents
                int size = boundedSize(bytes, idx, len);
                int strLen = boundedStrLen(bytes, idx + 4, idx + size);
                String seqId = new String(bytes, idx + 4, strLen - 1, StandardCharsets.UTF_8);
                int i = 0;
                while (4 + strLen + i < size) {
                    boundedSize(bytes, idx + 4 + strLen + i, idx + size);
                    Doc doc = new Doc();
                    i += BsonDecoder.decodeDocumentIn(doc, bytes, idx + 4 + strLen + i, getMaxBsonDepth());
                    addDoc(seqId, doc);
                }
                idx += 4 + strLen + i;
            } else {
                throw new RuntimeException("wrong section ID " + section);
            }
        }
        if ((getFlags() & CHECKSUM_PRESENT) != 0) {
            // #504: the checksum covers the WHOLE message - the 16-byte header plus every byte
            // before the trailing 4 - as mongod computes it (SERVER-28679: crc32c over
            // singleData(), i.e. from the start of the buffer, message.size() - kCrc32Size
            // bytes). parsePayload() only receives the payload, so the header is reconstructed
            // from the fields the decoder already set (size, message id, response to, opcode).
            int stored = readInt(bytes, idx);
            byte[] header = headerForChecksum(len + 4 - offset + 16);
            CRC32C c = new CRC32C();
            c.update(header, 0, header.length);
            c.update(bytes, offset, len - offset);
            int computed = (int) c.getValue();
            if (stored != computed) {
                // A mismatch means the sender and this receiver disagree about bytes that are
                // already on the wire - the stream cannot be trusted any more. Never a silent
                // acceptance (the old check was a Java assert, which is off by default) and
                // never an assert that tests can switch off: throw, so the connection is
                // closed on both the driver and the PoppyDB side.
                throw new OpMsgChecksumException(String.format(
                    "OP_MSG checksum mismatch: stored 0x%08x != computed 0x%08x "
                    + "(crc32c over header+body, messageLength=%d, requestId=%d, responseTo=%d)",
                    stored, computed, len + 4 - offset + 16, getMessageId(), getResponseTo()));
            }
        }
    }

    /**
     * The 16-byte standard message header of this message, little endian, for the CRC-32C
     * checksum (MOR-#504): messageLength, requestId, responseTo, opcode - the same four ints
     * {@link WireProtocolMessage#bytes()} writes, so a message that arrives checksummed is
     * covered over exactly the bytes it was covered over when it was sent.
     */
    private byte[] headerForChecksum(int messageLength) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(16);
        try {
            writeInt(messageLength, out);
            writeInt(getMessageId(), out);
            writeInt(getResponseTo(), out);
            writeInt(getOpCode(), out);
        } catch (IOException e) {
            throw new IllegalStateException("cannot build the OP_MSG header", e);
        }
        return out.toByteArray();
    }

    public byte[] getPayload() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeInt(flags, out);
        out.write((byte) 0); //section basic
        byte[] d = BsonEncoder.encodeDocument(firstDoc);
        out.write(d);
        if (documents != null) {
            for (String seqId : documents.keySet()) {
                ByteArrayOutputStream sectionOut = new ByteArrayOutputStream();
                writeString(seqId, sectionOut);
                for (var doc : documents.get(seqId)) {
                    sectionOut.write(BsonEncoder.encodeDocument(doc));
                }
                byte[] section = sectionOut.toByteArray();
                out.write((byte) 1);                 // section kind 1: document sequence
                writeInt(section.length + 4, out);   // per spec the size includes its own 4 bytes
                out.write(section);
            }
        }
        byte[] ret = out.toByteArray();
        if ((getFlags() & CHECKSUM_PRESENT) != 0) {
            // #504: mongod covers the whole message (header + everything before the checksum),
            // not only the payload - write the same bytes the reader verifies.
            int messageLength = ret.length + 16 + 4;
            CRC32C crc = new CRC32C();
            byte[] header = headerForChecksum(messageLength);
            crc.update(header, 0, header.length);
            crc.update(ret, 0, ret.length);
            writeInt((int) crc.getValue(), out);
            ret = out.toByteArray();
        }
        return ret;
    }

    @Override
    public int getOpCode() {
        return OpCode.OP_MSG.opCode;
    }

    public boolean hasCursor() {
        return firstDoc != null && firstDoc.containsKey("cursor");
    }

}
