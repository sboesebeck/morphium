package de.caluga.morphium.aggregation;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.bson.MongoMaxKey;
import de.caluga.morphium.driver.bson.MongoMinKey;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.bson.RegexOptions;
import de.caluga.morphium.driver.inmem.MongoNumbers;
import de.caluga.morphium.json.JsonParseException;
import de.caluga.morphium.json.JsonParser;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The conversions of values between BSON types, as {@code $convert} of MongoDB and its short forms do them. A conversion that is not possible is error 241, the only one
 * {@code onError} catches; everything wrong with the arguments has its own code. No message quotes a value.
 */
final class TypeConversion {

    /** the target of a conversion: the type alias and, for binData, the subtype */
    record Target(String type, int subtype) {
    }

    /** the optional arguments; {@code base} and {@code format} are {@code null} when not given */
    record Options(Integer base, String format, boolean bigEndian) {
        static final Options NONE = new Options(null, null, false);
    }

    private static final Target UUID_TARGET = new Target("binData", 4);

    /** the codes of the BSON types that {@code to} accepts as number */
    private static final Map<Integer, String> TYPE_CODES = Map.ofEntries(Map.entry(-1, "minKey"), Map.entry(0, "missing"), Map.entry(1, "double"),
            Map.entry(2, "string"), Map.entry(3, "object"), Map.entry(4, "array"), Map.entry(5, "binData"), Map.entry(6, "undefined"), Map.entry(7, "objectId"),
            Map.entry(8, "bool"), Map.entry(9, "date"), Map.entry(10, "null"), Map.entry(11, "regex"), Map.entry(12, "dbPointer"), Map.entry(13, "javascript"),
            Map.entry(14, "symbol"), Map.entry(15, "javascriptWithScope"), Map.entry(16, "int"), Map.entry(17, "timestamp"), Map.entry(18, "long"),
            Map.entry(19, "decimal"), Map.entry(127, "maxKey"));

    private static final Set<String> FORMATS = Set.of("base64", "base64url", "utf8", "hex", "uuid", "auto");

    private static final Pattern INTEGER = Pattern.compile("[+-]?[0-9]+");
    private static final Pattern FRACTION = Pattern.compile("[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?");
    private static final Pattern NOT_FINITE = Pattern.compile("(?i)[+-]?(?:nan|inf(?:inity)?)");
    private static final Pattern NOT_ZERO = Pattern.compile("^[^eE]*[1-9]");
    private static final Pattern UUID_TEXT = Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    /** a decimal takes 34 digits; a longer text would only cost time */
    private static final int MAX_DECIMAL_TEXT = 10_000;

    /** a packed bit vector grows by far more than eight times as a list: the same limit as for $range */
    private static final long MAX_LIST_BYTES = 100 * 1024 * 1024;

    /** the nesting mongod takes from a string */
    private static final int MAX_JSON_DEPTH = 200;

    private static final byte INT8_VECTOR = 0x03;
    private static final byte FLOAT32_VECTOR = 0x27;
    private static final byte PACKED_BIT_VECTOR = 0x10;
    private static final int VECTOR_SUBTYPE = 9;

    private TypeConversion() {
    }

    private static MorphiumDriverException error(int code, String message) {
        return Expr.expressionError(code, message);
    }

    /** a conversion that is not possible: what {@code onError} catches */
    private static MorphiumDriverException failed(String message) {
        return error(241, message + " in $convert with no onError value");
    }

    private static MorphiumDriverException unsupported(Object in, String target) {
        return failed("Unsupported conversion from " + Expr.bsonTypeName(in) + " to " + target);
    }

    // ---- the arguments -------------------------------------------------------------------------------------------------

    /** {@code to} as name, type number or document {@code {type, subtype}} */
    static Target target(Object to) {
        Object type = to instanceof Map<?, ?> m ? m.get("type") : to;
        String name = null;

        if (type instanceof String s) {
            if (!TYPE_CODES.containsValue(s)) {
                throw error(2, "Unknown type name in $convert");
            }

            name = s;
        } else if (type instanceof Number n) {
            double code = n.doubleValue();

            if (code != Math.rint(code)) {
                throw error(9, "In $convert, numeric 'to' argument is not an integer");
            }

            name = Math.abs(code) <= 127 ? TYPE_CODES.get((int) code) : null;

            if (name == null) {
                throw error(9, "In $convert, numeric value for 'to' does not correspond to a BSON type");
            }
        } else {
            throw error(9, "$convert's 'to' argument must be a string or number, but is " + Expr.bsonTypeName(type));
        }

        int subtype = 0;

        if (name.equals("binData") && to instanceof Map<?, ?> m && m.containsKey("subtype")) {
            subtype = subtype(m.get("subtype"));
        }

        return new Target(name, subtype);
    }

    private static int subtype(Object value) {
        if (!(value instanceof Number n)) {
            throw error(4341108, "For BinData, $convert's 'subtype' argument must be a number, but is " + Expr.bsonTypeName(value));
        }

        double d = n.doubleValue();

        if (d != Math.rint(d)) {
            throw error(4341106, "In $convert, numeric 'subtype' argument is not an integer");
        }

        if (!(d >= 0 && d <= 9 || d >= 128 && d <= 255)) {
            throw error(4341107, "In $convert, numeric value for 'subtype' does not correspond to a BinData type");
        }

        if (d == 2) {
            throw error(13016800, "$convert to BinData subtype ByteArrayDeprecated (2) is not allowed");
        }

        if (d == 7) {
            throw error(12910300, "$convert to BinData subtype Column (7) is not allowed");
        }

        return (int) d;
    }

    static Options options(Object base, Object format, Object byteOrder) {
        Integer radix = null;

        if (base != null) {
            if (!(base instanceof Number n) || n.doubleValue() != n.intValue()) {
                throw error(3501300, "In $convert, 'base' argument is not an integer");
            }

            radix = n.intValue();

            if (radix != 2 && radix != 8 && radix != 10 && radix != 16) {
                throw error(3501301, "In $convert, 'base' argument is not a valid base");
            }
        }

        if (format != null && !(format instanceof String)) {
            throw error(4341114, "$convert requires that 'format' be a string, found: " + Expr.bsonTypeName(format));
        }

        if (format != null && !FORMATS.contains(format)) {
            throw error(4341125, "Invalid 'format' argument for $convert");
        }

        if (byteOrder != null && !(byteOrder instanceof String)) {
            throw error(9130001, "$convert requires that 'byteOrder' be a string, found: " + Expr.bsonTypeName(byteOrder));
        }

        if (byteOrder != null && !byteOrder.equals("little") && !byteOrder.equals("big")) {
            throw error(9130002, "Invalid 'byteOrder' argument for $convert");
        }

        return new Options(radix, (String) format, "big".equals(byteOrder));
    }

    // ---- the conversion ------------------------------------------------------------------------------------------------

    /** converts a value that is not null */
    static Object convert(Object in, Target target, Options options) {
        return switch (target.type()) {
            case "bool" -> toBool(in);
            case "int" -> toInt(in, options);
            case "long" -> toLong(in, "long", options);
            case "double" -> toDouble(in, options);
            case "decimal" -> toDecimal(in, options);
            case "string" -> toText(in, options);
            case "objectId" -> toObjectId(in);
            case "date" -> toDate(in);
            case "binData" -> toBinData(in, target.subtype(), options);
            case "array" -> toArray(in);
            case "object" -> toDocument(in);
            default -> throw unsupported(in, target.type());
        };
    }

    private static Object toBool(Object in) {
        if (in instanceof Boolean) {
            return in;
        }

        // a number is false for zero only, every other value is true
        return !(in instanceof Number n && n.doubleValue() == 0);
    }

    private static Integer toInt(Object in, Options options) {
        if (in instanceof Date) {
            throw unsupported(in, "int");
        }

        // the range of an int counts for the double as it is: 2147483647.9 is too large
        if (in instanceof Number n && MongoNumbers.kind(n) == MongoNumbers.DOUBLE
                && (n.doubleValue() > Integer.MAX_VALUE || n.doubleValue() < Integer.MIN_VALUE)) {
            throw overflow();
        }

        long value = toLong(in, "int", options);

        if (value != (int) value) {
            throw overflow();
        }

        return (int) value;
    }

    private static MorphiumDriverException overflow() {
        return failed("Conversion would overflow target type");
    }

    /** the way to every whole number; {@code target} is the type asked for */
    private static long toLong(Object in, String target, Options options) {
        if (in instanceof Number n) {
            return truncate(n);
        }

        if (in instanceof Boolean b) {
            return b ? 1 : 0;
        }

        if (in instanceof String s) {
            return parseLong(s, options.base() == null ? 10 : options.base());
        }

        if (in instanceof Date d) {
            return d.getTime();
        }

        Binary binary = binaryOf(in);

        if (binary != null) {
            int length = binary.getData().length;

            if (length == 1 || length == 2 || length == 4 || length == 8 && target.equals("long")) {
                return readBytes(binary.getData(), options.bigEndian());
            }

            throw failed("Failed to convert binData to number because of invalid length");
        }

        throw unsupported(in, target);
    }

    /** towards zero, as far as a long reaches */
    private static long truncate(Number n) {
        if (MongoNumbers.kind(n) == MongoNumbers.INT || MongoNumbers.kind(n) == MongoNumbers.LONG) {
            return n.longValue();
        }

        double d = n.doubleValue();
        BigDecimal exact = MongoNumbers.kind(n) == MongoNumbers.DECIMAL ? MongoNumbers.toDecimal(n) : null;

        if (exact != null) {
            try {
                return exact.setScale(0, java.math.RoundingMode.DOWN).longValueExact();
            } catch (ArithmeticException e) {
                throw overflow();
            }
        }

        if (Double.isNaN(d)) {
            throw failed("Attempt to convert NaN value to integer type");
        }

        if (Double.isInfinite(d)) {
            throw failed("Attempt to convert infinity value to integer type");
        }

        // 2^63 is the first double above the range of a long
        if (d >= 0x1p63 || d < -0x1p63) {
            throw overflow();
        }

        return (long) d;
    }

    private static Double toDouble(Object in, Options options) {
        if (in instanceof Number n) {
            double d = n.doubleValue();

            if (Double.isInfinite(d) && MongoNumbers.toDecimal(n) != null) {
                throw overflow();
            }

            return d;
        }

        if (in instanceof Boolean b) {
            return b ? 1.0 : 0.0;
        }

        if (in instanceof String s) {
            return options.base() == null ? parseDouble(s) : (double) parseLong(s, options.base());
        }

        if (in instanceof Date d) {
            return (double) d.getTime();
        }

        Binary binary = binaryOf(in);

        if (binary != null) {
            int length = binary.getData().length;

            if (length == 4) {
                return (double) Float.intBitsToFloat((int) readBytes(binary.getData(), options.bigEndian()));
            }

            if (length == 8) {
                return Double.longBitsToDouble(readBytes(binary.getData(), options.bigEndian()));
            }

            throw failed("Failed to convert binData to number because of invalid length");
        }

        throw unsupported(in, "double");
    }

    /** a BigDecimal, or a Decimal128 for what a BigDecimal cannot hold: NaN, the infinities and -0 */
    private static Object toDecimal(Object in, Options options) {
        if (in instanceof BigDecimal || in instanceof Decimal128) {
            return in;
        }

        if (in instanceof Number n) {
            BigDecimal exact = MongoNumbers.toDecimal(n);
            double d = n.doubleValue();

            if (exact == null) {
                return Double.isNaN(d) ? Decimal128.NaN : d > 0 ? Decimal128.POSITIVE_INFINITY : Decimal128.NEGATIVE_INFINITY;
            }

            return d == 0 && 1 / d < 0 ? Decimal128.NEGATIVE_ZERO : exact;
        }

        if (in instanceof Boolean b) {
            return b ? BigDecimal.ONE : BigDecimal.ZERO;
        }

        if (in instanceof String s) {
            return options.base() == null ? parseDecimal(s) : BigDecimal.valueOf(parseLong(s, options.base()));
        }

        if (in instanceof Date d) {
            return BigDecimal.valueOf(d.getTime());
        }

        throw unsupported(in, "decimal");
    }

    // ---- numbers in strings --------------------------------------------------------------------------------------------

    private static void refuseHex(String s) {
        if (s.startsWith("0x") || s.startsWith("0X")) {
            throw failed("Illegal hexadecimal input");
        }
    }

    private static long parseLong(String s, int radix) {
        refuseHex(s);

        // parseLong takes the digits of every script, mongod those of ASCII
        if (!(radix == 10 ? INTEGER.matcher(s).matches() : s.chars().allMatch(c -> c < 128) && !s.isEmpty())) {
            throw failed("Failed to parse number");
        }

        try {
            return Long.parseLong(s, radix);
        } catch (NumberFormatException e) {
            throw failed("Failed to parse number");
        }
    }

    private static double parseDouble(String s) {
        refuseHex(s);

        if (NOT_FINITE.matcher(s).matches()) {
            double ret = s.toLowerCase(java.util.Locale.ROOT).endsWith("nan") ? Double.NaN : Double.POSITIVE_INFINITY;
            return s.startsWith("-") ? -ret : ret;
        }

        if (!FRACTION.matcher(s).matches()) {
            throw failed("Failed to parse number");
        }

        double ret = Double.parseDouble(s);

        if (Double.isInfinite(ret) || ret == 0 && NOT_ZERO.matcher(s).find()) {
            throw failed("Failed to parse number: out of range");
        }

        return ret;
    }

    private static Object parseDecimal(String s) {
        refuseHex(s);

        if (NOT_FINITE.matcher(s).matches()) {
            if (s.toLowerCase(java.util.Locale.ROOT).endsWith("nan")) {
                return Decimal128.NaN;
            }

            return s.startsWith("-") ? Decimal128.NEGATIVE_INFINITY : Decimal128.POSITIVE_INFINITY;
        }

        if (s.length() > MAX_DECIMAL_TEXT || !FRACTION.matcher(s).matches()) {
            throw failed("Failed to parse number");
        }

        try {
            BigDecimal ret = new BigDecimal(s).round(MathContext.DECIMAL128);
            // refuses what is out of the range of a decimal
            Decimal128 check = new Decimal128(ret);
            return ret.signum() == 0 && s.startsWith("-") ? Decimal128.parse("-" + check) : ret;
        } catch (NumberFormatException e) {
            throw failed("Failed to parse number: out of range");
        }
    }

    // ---- strings -------------------------------------------------------------------------------------------------------

    private static String toText(Object in, Options options) {
        if (in instanceof String s) {
            return s;
        }

        Binary binary = binaryOf(in);

        if (binary != null) {
            if (options.format() == null) {
                throw error(4341115, "Format must be speficied when converting from 'binData' to 'string'");
            }

            return encode(binary, options.format());
        }

        if (in instanceof Number n && options.base() != null) {
            return toBaseText(n, options.base());
        }

        if (in instanceof Map || in instanceof List) {
            StringBuilder ret = new StringBuilder();
            writeJson(ret, in);
            return ret.toString();
        }

        return scalarText(in);
    }

    private static String toBaseText(Number n, int radix) {
        BigDecimal exact = MongoNumbers.toDecimal(n);
        double d = n.doubleValue();
        long value;

        try {
            if (MongoNumbers.kind(n) == MongoNumbers.DOUBLE) {
                if (d != Math.rint(d) || d >= 0x1p63 || d < -0x1p63) {
                    throw new ArithmeticException();
                }

                value = (long) d;
            } else if (exact != null) {
                value = exact.longValueExact();
            } else if (d == 0) {
                // -0 as a decimal
                value = 0;
            } else {
                throw new ArithmeticException();
            }
        } catch (ArithmeticException e) {
            throw failed("Base conversion is not supported for non-integers");
        }

        return Long.toString(value, radix).toUpperCase(java.util.Locale.ROOT);
    }

    /** the text of a value that is neither a document nor an array */
    private static String scalarText(Object in) {
        if (in instanceof String s) {
            return s;
        }

        if (in instanceof Number n) {
            return numberToString(n);
        }

        if (in instanceof Boolean || in instanceof ObjectId || in instanceof MorphiumId) {
            return in.toString();
        }

        if (in instanceof Date d) {
            return Expr.DATE_TO_STRING.format(Instant.ofEpochMilli(d.getTime()));
        }

        if (in instanceof MongoTimestamp ts) {
            return "Timestamp(" + (ts.getTime() & 0xFFFFFFFFL) + ", " + (ts.getInc() & 0xFFFFFFFFL) + ")";
        }

        if (in instanceof Pattern p) {
            return "/" + p.pattern() + "/" + RegexOptions.fromFlags(p.flags());
        }

        if (in instanceof MongoMinKey) {
            return "MinKey";
        }

        if (in instanceof MongoMaxKey) {
            return "MaxKey";
        }

        Binary binary = binaryOf(in);

        if (binary != null) {
            return encode(binary, "auto");
        }

        throw unsupported(in, "string");
    }

    /** the compact JSON of mongod: what JSON has no type for is a string */
    private static void writeJson(StringBuilder out, Object value) {
        if (value instanceof Map<?, ?> m) {
            out.append('{');
            String separator = "";

            for (Map.Entry<?, ?> e : m.entrySet()) {
                out.append(separator);
                quote(out, String.valueOf(e.getKey()));
                out.append(':');
                writeJson(out, e.getValue());
                separator = ",";
            }

            out.append('}');
        } else if (value instanceof List<?> l) {
            out.append('[');

            for (int i = 0; i < l.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }

                writeJson(out, l.get(i));
            }

            out.append(']');
        } else if (value == null || value instanceof Boolean || value instanceof Number n && Double.isFinite(n.doubleValue())) {
            out.append(value == null ? "null" : scalarText(value));
        } else {
            quote(out, scalarText(value));
        }
    }

    private static void quote(StringBuilder out, String s) {
        out.append('"');

        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);

            switch (c) {
                case '"', '\\' -> out.append('\\').append(c);
                case '\b' -> out.append("\\b");
                case '\t' -> out.append("\\t");
                case '\n' -> out.append("\\n");
                case '\f' -> out.append("\\f");
                case '\r' -> out.append("\\r");
                default -> {
                    if (c < 0x20 || c == 0x7f) {
                        out.append("\\u00").append(HexFormat.of().toHexDigits((byte) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }

        out.append('"');
    }

    /** a number as mongod writes it */
    static String numberToString(Number n) {
        return switch (MongoNumbers.kind(n)) {
            case MongoNumbers.INT, MongoNumbers.LONG -> Long.toString(n.longValue());
            case MongoNumbers.DOUBLE -> doubleToString(n.doubleValue());
            // BigDecimal and Decimal128 write the same text
            default -> n.toString();
        };
    }

    /** the shortest text that reads back, with an exponent below 1e-4 and from 1e16 on: 1, 0.1, 1e-07, 1e+20 */
    private static String doubleToString(double d) {
        if (!Double.isFinite(d)) {
            return Double.toString(d);
        }

        if (d == 0) {
            return 1 / d < 0 ? "-0" : "0";
        }

        BigDecimal shortest = BigDecimal.valueOf(d);
        // Java writes at least two digits, one can be enough (5e-324)
        BigDecimal oneDigit = shortest.round(new MathContext(1));

        if (oneDigit.doubleValue() == d) {
            shortest = oneDigit;
        }

        shortest = shortest.stripTrailingZeros();
        int exponent = shortest.precision() - shortest.scale() - 1;

        if (exponent >= -4 && exponent < 16) {
            return shortest.toPlainString();
        }

        String digits = shortest.unscaledValue().abs().toString();
        StringBuilder ret = new StringBuilder(shortest.signum() < 0 ? "-" : "").append(digits.charAt(0));

        if (digits.length() > 1) {
            ret.append('.').append(digits, 1, digits.length());
        }

        ret.append(exponent < 0 ? "e-" : "e+");

        if (Math.abs(exponent) < 10) {
            ret.append('0');
        }

        return ret.append(Math.abs(exponent)).toString();
    }

    // ---- objectId and date ---------------------------------------------------------------------------------------------

    private static MorphiumId toObjectId(Object in) {
        if (in instanceof MorphiumId id) {
            return id;
        }

        if (in instanceof ObjectId id) {
            return new MorphiumId(id.toHexString());
        }

        if (in instanceof String s) {
            if (!ObjectId.isValid(s) || s.length() != 24) {
                throw failed("Failed to parse objectId");
            }

            return new MorphiumId(s);
        }

        throw unsupported(in, "objectId");
    }

    private static Date toDate(Object in) {
        if (in instanceof Date d) {
            return d;
        }

        // every number but an int
        if (in instanceof Number n && MongoNumbers.kind(n) != MongoNumbers.INT) {
            return new Date(truncate(n));
        }

        if (in instanceof MongoTimestamp ts) {
            return new Date(ts.getEpochMillis());
        }

        if (in instanceof MorphiumId id) {
            return new Date(id.getTime());
        }

        if (in instanceof ObjectId id) {
            return id.getDate();
        }

        if (in instanceof String s) {
            try {
                return Expr.parseDateString(s, "$convert");
            } catch (IllegalArgumentException e) {
                // the message of the parser quotes the value
                throw failed("Error parsing date string");
            }
        }

        throw unsupported(in, "date");
    }

    // ---- binData -------------------------------------------------------------------------------------------------------

    /** the subtype and bytes of a binData value, whatever class it arrives in; {@code null} for other values */
    private static Binary binaryOf(Object o) {
        if (o instanceof byte[] b) {
            return new Binary((byte) 0, b);
        }

        if (o instanceof Binary b) {
            return b;
        }

        if (o instanceof UUID u) {
            return new Binary((byte) 4, ByteBuffer.allocate(16).putLong(u.getMostSignificantBits()).putLong(u.getLeastSignificantBits()).array());
        }

        return null;
    }

    /** the class a wire driver reads this binData back as: byte[] for subtype 0, a UUID for subtype 4, else Binary */
    private static Object binData(int subtype, byte[] data) {
        if (subtype == 0) {
            return data;
        }

        if (subtype == 4 && data.length == 16) {
            ByteBuffer b = ByteBuffer.wrap(data);
            return new UUID(b.getLong(), b.getLong());
        }

        return new Binary((byte) subtype, data);
    }

    /** one to eight bytes as a signed number */
    private static long readBytes(byte[] data, boolean bigEndian) {
        long ret = 0;

        for (int i = 0; i < data.length; i++) {
            ret = ret << 8 | data[bigEndian ? i : data.length - 1 - i] & 0xff;
        }

        int unused = 64 - 8 * data.length;
        return ret << unused >> unused;
    }

    private static String encode(Binary binary, String format) {
        int subtype = binary.getType() & 0xff;
        byte[] data = binary.getData();
        boolean isUuid = subtype == 4 && data.length == 16;

        switch (format) {
            case "base64":
                return Base64.getEncoder().encodeToString(data);

            case "base64url":
                return Base64.getUrlEncoder().withoutPadding().encodeToString(data);

            case "hex":
                return HexFormat.of().withUpperCase().formatHex(data);

            case "utf8":
                try {
                    return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(data)).toString();
                } catch (CharacterCodingException e) {
                    throw failed("Failed to convert binData to string: invalid UTF-8");
                }

            case "uuid":
                if (!isUuid) {
                    throw failed("Failed to convert binData to string: it is no UUID");
                }

                return binData(subtype, data).toString();

            default:
                return isUuid ? binData(subtype, data).toString() : Base64.getEncoder().encodeToString(data);
        }
    }

    private static byte[] decode(String s, int subtype, String format) {
        if (format.equals("auto")) {
            throw failed("Failed to parse BinData: Invalid format 'auto'");
        }

        if (format.equals("uuid") != (subtype == 4)) {
            throw failed("Failed to parse BinData: subtype 4 and format 'uuid' go together");
        }

        try {
            switch (format) {
                case "base64":
                    // the decoder of Java does not ask for the padding, mongod does
                    if (s.length() % 4 != 0) {
                        throw new IllegalArgumentException();
                    }

                    return Base64.getDecoder().decode(s);

                case "base64url":
                    return Base64.getUrlDecoder().decode(s);

                case "hex":
                    return HexFormat.of().parseHex(s);

                case "utf8":
                    return s.getBytes(StandardCharsets.UTF_8);

                default:
                    if (!UUID_TEXT.matcher(s).matches()) {
                        throw new IllegalArgumentException();
                    }

                    return binaryOf(UUID.fromString(s)).getData();
            }
        } catch (IllegalArgumentException e) {
            throw failed("Failed to parse BinData");
        }
    }

    private static Object toBinData(Object in, int subtype, Options options) {
        Binary binary = binaryOf(in);

        if (binary != null) {
            if ((binary.getType() & 0xff) != subtype) {
                throw failed("Conversions between different BinData subtypes are not supported");
            }

            return in;
        }

        // the vector format has its subtype, whatever is asked for
        if (in instanceof List<?> l) {
            return new Binary((byte) VECTOR_SUBTYPE, vector(l));
        }

        byte[] data;

        if (in instanceof String s) {
            if (options.format() == null) {
                throw error(4341115, "Format must be speficied when converting from 'string' to 'binData'");
            }

            data = decode(s, subtype, options.format());
        } else if (in instanceof Number n && MongoNumbers.kind(n) != MongoNumbers.DECIMAL) {
            data = numberBytes(n, options.bigEndian());
        } else if (in instanceof Map<?, ?> m) {
            @SuppressWarnings("unchecked")
            Map<String, Object> document = (Map<String, Object>) m;
            data = BsonEncoder.encodeDocument(document);
        } else {
            throw unsupported(in, "binData");
        }

        if ((subtype == 3 || subtype == 5) && data.length != 16) {
            throw error(13016802, "$convert to BinData subtype " + subtype + " requires exactly 16 bytes");
        }

        return binData(subtype, data);
    }

    private static byte[] numberBytes(Number n, boolean bigEndian) {
        ByteOrder order = bigEndian ? ByteOrder.BIG_ENDIAN : ByteOrder.LITTLE_ENDIAN;

        return switch (MongoNumbers.kind(n)) {
            case MongoNumbers.INT -> ByteBuffer.allocate(4).order(order).putInt(n.intValue()).array();
            case MongoNumbers.LONG -> ByteBuffer.allocate(8).order(order).putLong(n.longValue()).array();
            default -> ByteBuffer.allocate(8).order(order).putDouble(n.doubleValue()).array();
        };
    }

    // ---- the vector format (binData subtype 9) -------------------------------------------------------------------------

    /**
     * A vector as mongod packs an array: float32 as soon as there is a double, packed bits for booleans, zeros and ones, int8
     * otherwise. Two bytes in front: the element type and the number of unused bits.
     */
    private static byte[] vector(List<?> list) {
        boolean doubles = false;
        boolean booleans = false;
        boolean bits = true;

        for (Object o : list) {
            if (o instanceof Boolean) {
                booleans = true;
            } else if (o instanceof Number n && MongoNumbers.kind(n) == MongoNumbers.INT) {
                if (n.intValue() < Byte.MIN_VALUE || n.intValue() > Byte.MAX_VALUE) {
                    throw failed("Converting a BSON array with integers larger than INT8 is not supported");
                }

                bits &= n.intValue() == 0 || n.intValue() == 1;
            } else if (o instanceof Number n && MongoNumbers.kind(n) == MongoNumbers.DOUBLE) {
                doubles = true;
            } else {
                throw failed("Converting array to BinData requires an array with numeric or bool content");
            }
        }

        if (doubles) {
            if (booleans) {
                throw error(16005, "can't convert from BSON type bool to double");
            }

            ByteBuffer ret = ByteBuffer.allocate(2 + 4 * list.size()).order(ByteOrder.LITTLE_ENDIAN).put(FLOAT32_VECTOR).put((byte) 0);

            for (Object o : list) {
                ret.putFloat(((Number) o).floatValue());
            }

            return ret.array();
        }

        if (bits) {
            byte[] ret = new byte[2 + (list.size() + 7) / 8];
            ret[0] = PACKED_BIT_VECTOR;
            ret[1] = (byte) ((8 - list.size() % 8) % 8);
            int i = 0;

            for (Object o : list) {
                if (Boolean.TRUE.equals(o) || o instanceof Number n && n.intValue() == 1) {
                    ret[2 + i / 8] |= (byte) (0x80 >> i % 8);
                }

                i++;
            }

            return ret;
        }

        if (booleans) {
            throw error(16003, "can't convert from BSON type bool to int");
        }

        byte[] ret = new byte[2 + list.size()];
        ret[0] = INT8_VECTOR;
        int i = 2;

        for (Object o : list) {
            ret[i++] = ((Number) o).byteValue();
        }

        return ret;
    }

    private static List<Object> vectorElements(byte[] data) {
        if (data.length < 2) {
            throw failed("Invalid BinData vector");
        }

        byte type = data[0];
        int padding = data[1] & 0xff;
        List<Object> ret = new ArrayList<>();

        if (type == PACKED_BIT_VECTOR) {
            long count = 8L * (data.length - 2) - padding;

            if (padding > 7 || count < 0) {
                throw failed("Invalid BinData vector");
            }

            if (16 * count > MAX_LIST_BYTES) {
                throw error(146, "$convert of a vector to an array would use too much memory");
            }

            for (int i = 0; i < count; i++) {
                ret.add((data[2 + i / 8] & 0x80 >> i % 8) != 0);
            }
        } else if (type == INT8_VECTOR && padding == 0) {
            for (int i = 2; i < data.length; i++) {
                ret.add((int) data[i]);
            }
        } else if (type == FLOAT32_VECTOR && padding == 0 && (data.length - 2) % 4 == 0) {
            ByteBuffer b = ByteBuffer.wrap(data, 2, data.length - 2).order(ByteOrder.LITTLE_ENDIAN);

            while (b.hasRemaining()) {
                ret.add((double) b.getFloat());
            }
        } else if (type != INT8_VECTOR && type != FLOAT32_VECTOR) {
            throw error(10506600, "Invalid dType for provided BinData vector");
        } else {
            throw failed("Invalid BinData vector");
        }

        return ret;
    }

    // ---- arrays and documents ------------------------------------------------------------------------------------------

    private static Object toArray(Object in) {
        if (in instanceof String s) {
            if (parseJson(s) instanceof List<?> l) {
                return l;
            }

            throw failed("Input doesn't match expected type 'array'");
        }

        Binary binary = binaryOf(in);

        if (binary != null) {
            if ((binary.getType() & 0xff) != VECTOR_SUBTYPE) {
                throw failed("Conversion from binData to array is only supported for bindata with the vector subtype");
            }

            return vectorElements(binary.getData());
        }

        throw unsupported(in, "array");
    }

    private static Object toDocument(Object in) {
        if (in instanceof String s) {
            if (parseJson(s) instanceof Map<?, ?> m) {
                return m;
            }

            throw failed("Input doesn't match expected type 'object'");
        }

        throw unsupported(in, "object");
    }

    /** plain JSON, an array or a document; numbers get the BSON types of mongod */
    private static Object parseJson(String s) {
        try {
            Object ret = JsonParser.parseStrict(s);

            if (ret instanceof Map || ret instanceof List) {
                return bsonNumbers(ret, 1);
            }
        } catch (JsonParseException | NumberFormatException e) {
            // the same answer as for a scalar; the parser never quotes the text
        }

        throw failed("Input doesn't represent valid JSON");
    }

    private static Object bsonNumbers(Object value, int depth) {
        if (depth > MAX_JSON_DEPTH && (value instanceof Map || value instanceof List)) {
            throw failed("Input doesn't represent valid JSON: it is nested too deeply");
        }

        if (value instanceof Map<?, ?> m) {
            Map<Object, Object> ret = new LinkedHashMap<>();
            m.forEach((k, v) -> ret.put(k, bsonNumbers(v, depth + 1)));
            return ret;
        }

        if (value instanceof List<?> l) {
            List<Object> ret = new ArrayList<>(l.size());

            for (Object o : l) {
                ret.add(bsonNumbers(o, depth + 1));
            }

            return ret;
        }

        if (value instanceof Long n) {
            return MongoNumbers.narrow(n);
        }

        // a whole number beyond a long is a double
        double d = value instanceof BigInteger || value instanceof Double ? ((Number) value).doubleValue() : 0;

        if (Double.isInfinite(d)) {
            throw failed("Input doesn't represent valid JSON");
        }

        return value instanceof BigInteger ? (Object) d : value;
    }

    /** the short form {@code $toUUID} */
    static Object toUuid(Object in) {
        return convert(in, UUID_TARGET, new Options(null, "uuid", false));
    }
}
