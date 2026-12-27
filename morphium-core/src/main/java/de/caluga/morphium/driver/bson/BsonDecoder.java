package de.caluga.morphium.driver.bson;
/**
 * Created by stephan on 29.10.15.
 */

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;

import java.io.UnsupportedEncodingException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.Pattern;

/**
 * decoding BSON coming from mongodb
 **/
@SuppressWarnings("WeakerAccess")
public class BsonDecoder {

    /**
     * The default: no limit. Replies may be deeper than any limit for requests, and a replica that refuses a document
     * its primary holds would never get past it.
     */
    public static final int UNLIMITED_DEPTH = Integer.MAX_VALUE;

    public static Map<String, Object> decodeDocument(byte[] in) throws UnsupportedEncodingException {
        Doc ret = Doc.of();
        decodeDocumentIn(ret, in, 0);
        return ret;
    }

    /**
     * Decodes a document as the server holds it: like {@link #decodeDocument(byte[])}, but a BSON timestamp (type 0x11) stays a {@link MongoTimestamp}.
     * {@link #decodeDocument(byte[])} returns its 64 bit value as a {@code Long}, which cannot be told from an int64 any more; the server orders and types the two
     * differently. The InMemoryDriver, which IS the server for its documents, uses this one for the values of a command (#336).
     */
    public static Map<String, Object> decodeDocumentKeepingTimestamps(byte[] in) throws UnsupportedEncodingException {
        Doc ret = Doc.of();
        decodeDocumentIn(ret, in, 0, true, UNLIMITED_DEPTH, 0);
        return ret;
    }

    public static int decodeDocumentIn(Map<String, Object> ret, byte[] in, int startIndex) throws UnsupportedEncodingException {
        return decodeDocumentIn(ret, in, startIndex, UNLIMITED_DEPTH);
    }

    /**
     * @param maxDepth how many documents and arrays may be nested below the root document, a javascript scope counts two
     * @throws BsonNestingException if the document is nested deeper
     */
    public static int decodeDocumentIn(Map<String, Object> ret, byte[] in, int startIndex, int maxDepth) throws UnsupportedEncodingException {
        return decodeDocumentIn(ret, in, startIndex, false, maxDepth, 0);
    }

    private static int decodeDocumentIn(Map<String, Object> ret, byte[] in, int startIndex, boolean keepTimestamps, int maxDepth, int depth)
            throws UnsupportedEncodingException {
        // checked on entry, i.e. before this container is read and before any further recursion
        if (depth > maxDepth) {
            throw new BsonNestingException(maxDepth);
        }

        int sz = readInt(in, startIndex);

        if (sz > in.length) {
            throw new RuntimeException("error - size differs! read " + sz + " but buffer is " + in.length);
        }

        for (int idx = startIndex + 4; startIndex - 4 - idx < sz;) {
            String name;
            byte type = in[idx++];

            if (type == 0) {
                break; //end of document
            }

            int l = 0;

            while (in[idx + l] != 0) {
                l++;
            }

            name = new String(in, idx, l, StandardCharsets.UTF_8);
            idx += l + 1; //trailling 0
            Object value;

            switch (type) {
                case 0x01:
                    //double
                    long lng = readLong(in, idx);
                    value = Double.longBitsToDouble(lng);
                    idx += 8;
                    break;

                case 0x02:
                    //string
                    int strlen = readInt(in, idx);
                    value = new String(in, idx + 4, strlen - 1, StandardCharsets.UTF_8);
                    idx += strlen + 4;
                    break;

                case 0x03:
                    //document
                    Doc doc = Doc.of();
                    int len = decodeDocumentIn(doc, in, idx, keepTimestamps, maxDepth, depth + 1);
                    value = doc;
                    idx += len;
                    break;

                case 0x04:
                    //array
                    doc = Doc.of();
                    len = decodeDocumentIn(doc, in, idx, keepTimestamps, maxDepth, depth + 1);
                    List<Object> lst = new ArrayList<>();

                    for (int i = 0; i < doc.size(); i++) {
                        lst.add(doc.get("" + i));
                    }

                    value = lst;
                    idx += len;
                    break;

                case 0x05:
                    int boblen = readInt(in, idx);
                    byte subtype = in[idx + 4];

                    if (subtype == 0x03) {
                        //UUID
                        //Assuming java legacy
                        UUID u = new UUID(readLong(in, idx + 5), readLong(in, idx + 13));
                        value = u;
                    } else if (subtype == 0x04) {
                        //UUID Standard rep?
                        UUID u = new UUID(readLongBigEndian(in, idx + 5), readLongBigEndian(in, idx + 13));
                        value = u;
                    } else {
                        byte[] bobdata = new byte[boblen];
                        System.arraycopy(in, idx + 5, bobdata, 0, boblen);
                        value = bobdata;
                    }

                    idx += boblen + 5;
                    break;

                case 0x0e:

                //deprecated
                case 0x0c:

                //pointer - deprecated
                case 0x06:
                    //undefined / deprecated
                    throw new RuntimeException("deprecated type detected!");

                case 0x07:
                    //MongoId
                    value = new MorphiumId(in, idx);
                    idx += 12;
                    break;

                case 0x08:
                    //boolean
                    value = in[idx] == 0x01;
                    idx++;
                    break;

                case 0x09:
                    //Datetime
                    lng = readLong(in, idx);
                    idx += 8;
                    value = new Date(lng);
                    break;

                case 0x0a:
                    //null
                    value = null;
                    break;

                case 0x0b:
                    //regex
                    l = 0;

                    while (in[idx + l] != 0) {
                        l++;
                    }

                    String pattern = new String(in, idx, l, StandardCharsets.UTF_8);
                    idx += l + 1;
                    l = 0;

                    while (in[idx + l] != 0) {
                        l++;
                    }

                    String opts = new String(in, idx, l, StandardCharsets.UTF_8);
                    idx += l + 1;
                    // MOR-133: i, m, s, u, x; any other letter (also l, which is not LITERAL) is ignored
                    value = Pattern.compile(pattern, RegexOptions.toFlagsLenient(opts));
                    break;

                case 0x0d:
                        //javascript
                        strlen = readInt(in, idx);
                        String code = new String(in, idx + 4, strlen - 1, StandardCharsets.UTF_8);
                        value = new MongoJSScript(code);
                        idx += strlen + 4;
                        break;

                    case 0x0f:
                            //javascript w/ scope
                            //first 4 bytes the whole length
                            strlen = readInt(in, idx + 4);
                            code = new String(in, idx + 8, strlen - 1, StandardCharsets.UTF_8);
                            Doc scope = Doc.of();
                            // code with scope counts two levels: the wrapper and the scope
                            int doclen = decodeDocumentIn(scope, in, idx + 8 + strlen, keepTimestamps, maxDepth, depth + 2);
                            value = new MongoJSScript(code, scope);
                            idx += doclen + 8 + strlen;
                            break;

                        case 0x10:
                                //32 bit int
                                value = readInt(in, idx);
                                idx += 4;
                                break;

                            case 0x11:

                                //timestamp - internal
                                //                    throw new RuntimeException("Got internaltimestamp");
                                if (keepTimestamps) {
                                    value = new MongoTimestamp(readLong(in, idx));
                                    idx += 8;
                                    break;
                                }

                                case 0x12:
                                        //64 bit long
                                        value = readLong(in, idx);
                                        idx += 8;
                                        break;

                                    case 0x13: {
                                            //decimal128: low 64 bits little-endian first, then high (IEEE 754-2008 BID)
                                            long decLow = readLong(in, idx);
                                            long decHigh = readLong(in, idx + 8);
                                            org.bson.types.Decimal128 dec = org.bson.types.Decimal128.fromIEEE754BIDEncoding(decHigh, decLow);
                                            try {
                                                value = dec.bigDecimalValue();
                                            } catch (ArithmeticException e) {
                                                value = dec;   //NaN/Infinity have no BigDecimal representation
                                            }
                                            idx += 16;
                                            break;
                                        }

                                    case (byte) 0xff:
                                            //min key
                                            value = new MongoMinKey();
                                            break;

                                        case 0x7f:
                                                //max key
                                                value = new MongoMaxKey();
                                                break;

                                            default:
                                                    throw new RuntimeException("unknown data type: " + in[idx]);
                                                }

            ret.put(name, value);
        }

        return sz;
    }

    public static int readInt(byte[] bytes, int idx) {
        return (bytes[idx] & 0xFF) | (bytes[idx + 1] & 0xFF) << 8 | (bytes[idx + 2] & 0xFF) << 16 | ((bytes[idx + 3] & 0xFF) << 24);
    }

    public static long readLongBigEndian(byte[] bytes, int idx) {
        return ((long)(bytes[idx + 7] & 0xFF)) | ((long)(bytes[idx + 6] & 0xFF) << 8) | ((long)(bytes[idx + 5] & 0xFF) << 16) | ((long)(bytes[idx + 4] & 0xFF) << 24)
            | ((long)(bytes[idx + 3] & 0xFF) << 32) | ((long)(bytes[idx + 2] & 0xFF) << 40) | ((long)(bytes[idx + 1] & 0xFF) << 48) | ((long)(bytes[idx + 0] & 0xFF) << 56);
    }

    public static long readLong(byte[] bytes, int idx) {
        return ((long)((bytes[idx] & 0xFF))) | ((long)((bytes[idx + 1] & 0xFF)) << 8) | ((long)(bytes[idx + 2] & 0xFF) << 16) | ((long)(bytes[idx + 3] & 0xFF) << 24)
            | ((long)(bytes[idx + 4] & 0xFF) << 32) | ((long)(bytes[idx + 5] & 0xFF) << 40) | ((long)(bytes[idx + 6] & 0xFF) << 48) | ((long)(bytes[idx + 7] & 0xFF) << 56);
    }
}
