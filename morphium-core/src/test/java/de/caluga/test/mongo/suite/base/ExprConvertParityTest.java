package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/** #629: $convert and its short forms */
@Tag("core")
public class ExprConvertParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_convert_parity";
    private static final long MILLIS = 1798712430123L;
    private static final UUID ID = UUID.fromString("0e3b9063-8abd-4eb3-9f9f-f4c59fd30a60");
    private static final String OID = "5ab9c3da31c2ab715d421285";

    private static BigDecimal dec(String s) {
        return new BigDecimal(s);
    }

    private static byte[] b64(String s) {
        return Base64.getDecoder().decode(s);
    }

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, doc("_id", 1, "i", 5, "neg", -300, "l", 5000000000L, "d", 1.9, "big", 1e20, "nan", Double.NaN, "inf", Double.POSITIVE_INFINITY,
                          "dec", dec("2.7"), "decbig", dec("1E+30"), "t", true, "sint", "42", "splus", "+42", "sdbl", "1.5", "sexp", "1e3",
                          "sspace", " 42", "sempty", "", "shex", "0x1f", "slong", "9223372036854775808", "soid", OID, "sdate", "2026-12-31T10:20:30Z",
                          "suuid", ID.toString(), "sarr", "[1, \"a\"]", "sobj", "{\"a\": 1}", "oid", new MorphiumId(OID), "date", new Date(MILLIS),
                          "ts", new MongoTimestamp(1700000000, 1), "bin4", b64("BQAAAA=="), "bin8", b64("AAAAAAAA+D8="), "bin3", b64("AQID"),
                          "uuid", ID, "other", new Binary((byte) 128, b64("AQID")), "arr", list(1, 2), "arrm", list(1, "a", null),
                          "arrd", list(1.5, 2.5), "obj", doc("x", 1, "y", "z"), "re", Pattern.compile("a.b", Pattern.CASE_INSENSITIVE), "n", null));
    }

    private static Map<String, Object> convert(Object input, Object to, Object... more) {
        Map<String, Object> ret = doc("input", input, "to", to);
        ret.putAll(doc(more));
        return op("$convert", ret);
    }

    private static Map<String, Object> binData(int subtype) {
        return doc("type", "binData", "subtype", subtype);
    }

    private static void checkBytes(Morphium m, String base64, Object expression) throws Exception {
        Object actual = eval(m, COLL, expression);
        assertInstanceOf(byte[].class, actual, String.valueOf(expression));
        assertArrayEquals(b64(base64), (byte[]) actual, String.valueOf(expression));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void numbersAndBooleans(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 5.0, convert("$i", "double"));
            check(m, COLL, 5L, convert("$i", "long"));
            check(m, COLL, dec("5"), convert("$i", "decimal"));
            check(m, COLL, "5", convert("$i", "string"));
            check(m, COLL, true, convert("$i", "bool"));
            check(m, COLL, false, convert(0, "bool"));
            check(m, COLL, false, convert(dec("0.0"), "bool"));
            check(m, COLL, true, convert("$sempty", "bool"));
            check(m, COLL, new Date(5000000000L), convert("$l", "date"));
            check(m, COLL, new Date(1L), convert("$d", "date"));
            check(m, COLL, 1, convert("$d", "int"));
            check(m, COLL, -1L, convert(-1.9, "long"));
            check(m, COLL, 2, convert("$dec", "int"));
            check(m, COLL, 2147483647, convert(dec("2147483647.5"), "int"));
            check(m, COLL, 1, convert("$t", "int"));
            check(m, COLL, 0.0, convert(false, "double"));
            check(m, COLL, dec("1.9"), convert("$d", "decimal"));
            check(m, COLL, 1e30, convert("$decbig", "double"));
            check(m, COLL, Decimal128.NaN, convert("$nan", "decimal"));
            check(m, COLL, Decimal128.POSITIVE_INFINITY, convert("$inf", "decimal"));

            for (Object input : List.of("$l", "$big", 2147483647.9)) {
                refused(m, COLL, 241, convert(input, "int"));
            }

            for (String to : List.of("int", "long", "date")) {
                refused(m, COLL, 241, convert("$nan", to));
                refused(m, COLL, 241, convert("$inf", to));
                refused(m, COLL, 241, convert("$decbig", to));
            }

            refused(m, COLL, 241, convert("$i", "date"));
            refused(m, COLL, 241, convert("$i", "objectId"));
            refused(m, COLL, 241, convert("$i", "array"));
            refused(m, COLL, 241, convert("$i", "object"));
            refused(m, COLL, 241, convert("$t", "binData"));
            refused(m, COLL, 241, convert("$dec", "binData"));
            refused(m, COLL, 241, convert("$re", "int"));
            refused(m, COLL, 241, convert("$obj", "object"));
            refused(m, COLL, 241, convert("$arr", "array"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void toStringForms(Morphium m) throws Exception {
        try (m) {
            docs(m);
            Object[][] doubles = {{0.1, "0.1"}, {1e-7, "1e-07"}, {0.000001, "1e-06"}, {0.0001, "0.0001"}, {123456789012.0, "123456789012"},
                {-0.0, "-0"}, {1.0, "1"}, {1e15, "1000000000000000"}, {1e16, "1e+16"}, {1e20, "1e+20"}, {1.0 / 3, "0.3333333333333333"},
                {Double.MIN_VALUE, "5e-324"}, {Double.MAX_VALUE, "1.7976931348623157e+308"}, {Double.NaN, "NaN"},
                {Double.NEGATIVE_INFINITY, "-Infinity"}};

            for (Object[] d : doubles) {
                check(m, COLL, d[1], convert(d[0], "string"));
            }

            check(m, COLL, "1.50", convert(dec("1.50"), "string"));
            check(m, COLL, "1E+30", convert("$decbig", "string"));
            check(m, COLL, "true", convert("$t", "string"));
            check(m, COLL, OID, convert("$oid", "string"));
            check(m, COLL, "2026-12-31T10:20:30.123Z", convert("$date", "string"));
            check(m, COLL, "Timestamp(1700000000, 1)", convert("$ts", "string"));
            check(m, COLL, "/a.b/i", convert("$re", "string"));
            check(m, COLL, "[1,2]", convert("$arr", "string"));
            check(m, COLL, "[1,\"a\",null]", convert("$arrm", "string"));
            check(m, COLL, "{\"x\":1,\"y\":\"z\"}", convert("$obj", "string"));
            check(m, COLL, "[1,1.5,\"NaN\",1e+20,5,1.50,\"" + OID + "\",\"2026-12-31T10:20:30.123Z\",\"q\\\"\\\\/\\n\\u0001\"]",
                  convert(list(1.0, 1.5, "$nan", "$big", 5L, dec("1.50"), "$oid", "$date", "q\"\\/\n\u0001"), "string"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void fromStrings(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 42, convert("$sint", "int"));
            check(m, COLL, 42L, convert("$splus", "long"));
            check(m, COLL, 1.5, convert("$sdbl", "double"));
            check(m, COLL, 1000.0, convert("$sexp", "double"));
            check(m, COLL, dec("1E+3"), convert("$sexp", "decimal"));
            check(m, COLL, 9.223372036854776E18, convert("$slong", "double"));
            check(m, COLL, dec("9223372036854775808"), convert("$slong", "decimal"));
            check(m, COLL, 0.5, convert(".5", "double"));
            check(m, COLL, 5.0, convert("5.", "double"));
            check(m, COLL, Double.NaN, convert("nan", "double"));
            check(m, COLL, Double.NEGATIVE_INFINITY, convert("-inf", "double"));
            check(m, COLL, Decimal128.NaN, convert("NaN", "decimal"));
            check(m, COLL, Decimal128.POSITIVE_INFINITY, convert("+Infinity", "decimal"));

            for (String s : List.of("$sdbl", "$sexp", "$sspace", "$sempty", "$shex", "$slong", "NaN", "Infinity", "1_000", "-", "++1", "1d")) {
                refused(m, COLL, 241, convert(s, "int"));
                refused(m, COLL, 241, convert(s, "long"));
            }

            for (String s : List.of("$sspace", "$sempty", "$shex", "42 ", "1_000", "-", "++1", "1d", "abc")) {
                refused(m, COLL, 241, convert(s, "double"));
                refused(m, COLL, 241, convert(s, "decimal"));
            }

            refused(m, COLL, 241, convert("1e400", "double"));
            refused(m, COLL, 241, convert("1e-400", "double"));
            check(m, COLL, true, convert("$sempty", "bool"));
            check(m, COLL, new MorphiumId(OID), convert("$soid", "objectId"));
            refused(m, COLL, 241, convert("$sint", "objectId"));
            check(m, COLL, new Date(1798712430000L), convert("$sdate", "date"));
            refused(m, COLL, 241, convert("$sint", "date"));
            check(m, COLL, list(1, "a"), convert("$sarr", "array"));
            check(m, COLL, doc("a", 1), convert("$sobj", "object"));
            check(m, COLL, list(1, 2.5, 1.0, 2147483648L, 9.223372036854776E18, true, null, doc("$oid", "x")),
                  convert("[1, 2.5, 1.0, 2147483648, 9223372036854775808, true, null, {\"$oid\": \"x\"}]", "array"));

            for (String s : List.of("$sint", "[1,]", "[1] x", "[1", "{a:1}", "{'a':1}", "[NaN]", "[01]", "[+1]", "[.5]", "[1e400]", "[1 2]", "{\"a\" 1}")) {
                refused(m, COLL, 241, convert(s, "array"));
            }

            check(m, COLL, true, op("$isArray", list(convert("[".repeat(200) + "]".repeat(200), "array"))));
            refused(m, COLL, 241, convert("[".repeat(201) + "]".repeat(201), "array"));
            refused(m, COLL, 241, convert("[".repeat(100_000) + "]".repeat(100_000), "array"));
            refused(m, COLL, 241, convert("$sobj", "array"));
            refused(m, COLL, 241, convert("$sarr", "object"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void fromDatesIdsAndTimestamps(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, (double) MILLIS, convert("$date", "double"));
            check(m, COLL, MILLIS, convert("$date", "long"));
            check(m, COLL, dec("" + MILLIS), convert("$date", "decimal"));
            check(m, COLL, new Date(1522123738000L), convert("$oid", "date"));
            check(m, COLL, new MorphiumId(OID), convert("$oid", "objectId"));
            check(m, COLL, new Date(1700000000000L), convert("$ts", "date"));
            refused(m, COLL, 241, convert("$date", "int"));
            refused(m, COLL, 241, convert("$ts", "long"));
            refused(m, COLL, 241, convert("$oid", "long"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void toBinData(Morphium m) throws Exception {
        try (m) {
            docs(m);
            checkBytes(m, "BQAAAA==", convert("$i", "binData"));
            checkBytes(m, "1P7//w==", convert("$neg", "binData"));
            checkBytes(m, "APIFKgEAAAA=", convert("$l", "binData"));
            checkBytes(m, "ZmZmZmZm/j8=", convert("$d", "binData"));
            checkBytes(m, "AAAABQ==", convert("$i", "binData", "byteOrder", "big"));
            checkBytes(m, "FQAAABB4AAEAAAACeQACAAAAegAA", convert("$obj", "binData"));
            checkBytes(m, "AQID", convert("$bin3", "binData"));
            checkBytes(m, "AQID", convert("AQID", "binData", "format", "base64"));
            checkBytes(m, "AQ==", convert("AQ", "binData", "format", "base64url"));
            checkBytes(m, "+/8=", convert("-_8", "binData", "format", "base64url"));
            checkBytes(m, "AQID", convert("010203", "binData", "format", "hex"));
            checkBytes(m, "aGk=", convert("hi", "binData", "format", "utf8"));
            check(m, COLL, ID, convert("$suuid", binData(4), "format", "uuid"));
            check(m, COLL, ID, convert("$uuid", binData(4)));
            check(m, COLL, new Binary((byte) 128, b64("AQID")), convert("$other", binData(128)));
            check(m, COLL, new Binary((byte) 1, b64("AQID")), convert("AQID", binData(1), "format", "base64"));
            check(m, COLL, new Binary((byte) 4, b64("BQAAAA==")), convert("$i", binData(4)));
            // arrays are the vector format, whatever subtype is asked for
            check(m, COLL, new Binary((byte) 9, b64("AwABAg==")), convert("$arr", "binData"));
            check(m, COLL, new Binary((byte) 9, b64("JwAAAMA/AAAgQA==")), convert("$arrd", binData(0)));
            check(m, COLL, new Binary((byte) 9, b64("AwABgH8=")), convert(list(1, -128, 127), "binData"));
            check(m, COLL, new Binary((byte) 9, b64("JwAAAIA/AAAgQA==")), convert(list(1, 2.5), "binData"));
            check(m, COLL, new Binary((byte) 9, b64("EAWg")), convert(list(true, false, true), "binData"));
            check(m, COLL, new Binary((byte) 9, b64("EAZA")), convert(list(0, 1), "binData"));
            check(m, COLL, new Binary((byte) 9, b64("EAA=")), convert(list(), "binData"));
            refused(m, COLL, 241, convert(list(128), "binData"));
            refused(m, COLL, 241, convert("$arrm", "binData"));
            refused(m, COLL, 241, convert(list(1L), "binData"));
            refused(m, COLL, 241, convert("$uuid", "binData"));
            refused(m, COLL, 241, convert("$bin3", binData(4)));
            refused(m, COLL, 241, convert("!!", "binData", "format", "base64"));
            refused(m, COLL, 241, convert("AQ", "binData", "format", "base64"));
            refused(m, COLL, 241, convert("abc", "binData", "format", "hex"));
            refused(m, COLL, 241, convert("hi", "binData", "format", "auto"));
            refused(m, COLL, 241, convert("$suuid", binData(0), "format", "uuid"));
            refused(m, COLL, 241, convert("AQID", binData(4), "format", "base64"));
            refused(m, COLL, 13016802, convert("$i", binData(5)));
            refused(m, COLL, 13016800, convert("$i", binData(2)));
            refused(m, COLL, 12910300, convert("$i", binData(7)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void fromBinData(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 5, convert("$bin4", "int"));
            check(m, COLL, 83886080, convert("$bin4", "int", "byteOrder", "big"));
            check(m, COLL, 5L, convert("$bin4", "long"));
            check(m, COLL, -1, convert(b64("/w=="), "int"));
            check(m, COLL, 1.5, convert("$bin8", "double"));
            check(m, COLL, 4609434218613702656L, convert("$bin8", "long"));
            check(m, COLL, "AQID", convert("$bin3", "string", "format", "base64"));
            check(m, COLL, "AQID", convert("$bin3", "string", "format", "auto"));
            check(m, COLL, "010203", convert("$bin3", "string", "format", "hex"));
            check(m, COLL, "q837_w", convert(b64("q837/w=="), "string", "format", "base64url"));
            check(m, COLL, "ABCDFBFF", convert(b64("q837/w=="), "string", "format", "hex"));
            check(m, COLL, ID.toString(), convert("$uuid", "string", "format", "auto"));
            check(m, COLL, ID.toString(), convert("$uuid", "string", "format", "uuid"));
            check(m, COLL, list(1.5, 2.5), convert(new Binary((byte) 9, b64("JwAAAMA/AAAgQA==")), "array"));
            check(m, COLL, list(1, 2), convert(new Binary((byte) 9, b64("AwABAg==")), "array"));
            check(m, COLL, list(true, false, true), convert(new Binary((byte) 9, b64("EAWg")), "array"));
            check(m, COLL, true, convert("$bin3", "bool"));
            refused(m, COLL, 241, convert("$bin3", "int"));
            refused(m, COLL, 241, convert("$bin8", "int"));
            refused(m, COLL, 241, convert("$bin3", "array"));
            refused(m, COLL, 241, convert("$bin3", "date"));
            refused(m, COLL, 241, convert("$bin3", "decimal"));
            refused(m, COLL, 241, convert("$bin3", "string", "format", "uuid"));
            refused(m, COLL, 241, convert(b64("//4="), "string", "format", "utf8"));
            refused(m, COLL, 4341115, convert("$bin3", "string"));
            refused(m, COLL, 4341115, convert("$sint", "binData", "onError", "E"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void options(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, "E", convert("abc", "int", "onError", "E"));
            check(m, COLL, 3, convert("abc", "int", "onError", op("$add", list(1, 2))));
            check(m, COLL, null, convert("abc", "int", "onError", null));
            check(m, COLL, "E", convert("$sint", "regex", "onError", "E"));
            check(m, COLL, "E", convert("$sint", 17, "onError", "E"));
            check(m, COLL, "N", convert("$nope", "int", "onNull", "N"));
            check(m, COLL, "N", convert("$n", null, "onNull", "N"));
            check(m, COLL, null, convert("$nope", "int"));
            check(m, COLL, null, convert("$sint", null, "onNull", "N"));
            check(m, COLL, null, convert("$sint", "$nope"));
            // onNull and onError are only evaluated when they are needed; from a field, or the server folds the constant before
            Object byZero = op("$divide", list(1, op("$subtract", list("$_id", 1))));
            check(m, COLL, 1, convert("$_id", "int", "onNull", byZero, "onError", byZero));
            check(m, COLL, 42, convert("$sint", 16));
            check(m, COLL, 42L, convert("$sint", 18.0));
            check(m, COLL, 42, convert("$sint", doc("type", "int")));
            refused(m, COLL, 2, convert("$sint", "foo", "onError", "E"));
            refused(m, COLL, 2, convert("$nope", "foo", "onNull", "N"));
            refused(m, COLL, 9, convert("$sint", 1.5));
            refused(m, COLL, 9, convert("$sint", 255, "onError", "E"));
            refused(m, COLL, 9, convert("$sint", true));
            refused(m, COLL, 9, op("$convert", doc("input", "$sint")));
            refused(m, COLL, 9, op("$convert", doc("to", "int")));
            refused(m, COLL, 9, convert("$sint", "int", "foo", 1));
            refused(m, COLL, 2, convert(op("$divide", list(1, 0)), "int", "onError", "E"));
            refused(m, COLL, 4341125, convert("$bin3", "string", "format", "foo", "onError", "E"));
            refused(m, COLL, 4341114, convert("$i", "int", "format", 5));
            refused(m, COLL, 9130002, convert("$bin4", "int", "byteOrder", "foo", "onError", "E"));
            refused(m, COLL, 9130001, convert("$bin4", "int", "byteOrder", 5));
            refused(m, COLL, 3501301, convert("5", "int", "base", 3, "onError", "E"));
            refused(m, COLL, 3501300, convert("5", "int", "base", 2.5, "onError", "E"));
            refused(m, COLL, 4341107, convert("$bin3", binData(256)));
            refused(m, COLL, 4341108, convert("$bin3", doc("type", "binData", "subtype", "a")));
            refused(m, COLL, 4341106, convert("$bin3", doc("type", "binData", "subtype", 1.5)));
            check(m, COLL, 5, convert("5", "int", "base", null));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void bases(Morphium m) throws Exception {
        try (m) {
            docs(m);
            requireMongo(m, 8, 3);
            check(m, COLL, 5, convert("101", "int", "base", 2));
            check(m, COLL, -5, convert("-101", "int", "base", 2));
            check(m, COLL, 255, convert("FF", "int", "base", 16));
            check(m, COLL, 255.0, convert("ff", "double", "base", 16));
            check(m, COLL, dec("255"), convert("ff", "decimal", "base", 16));
            check(m, COLL, 15, convert("17", "int", "base", 8));
            check(m, COLL, "-100101100", convert("$neg", "string", "base", 2));
            check(m, COLL, "12A05F200", convert("$l", "string", "base", 16));
            check(m, COLL, "101", convert(5.0, "string", "base", 2));
            check(m, COLL, "5", convert("$i", "string", "base", 16));
            refused(m, COLL, 241, convert("2", "int", "base", 2));
            refused(m, COLL, 241, convert("0b101", "int", "base", 2));
            refused(m, COLL, 241, convert("0x1f", "int", "base", 16));
            refused(m, COLL, 241, convert("ffffffffff", "int", "base", 16));
            refused(m, COLL, 241, convert("$d", "string", "base", 2));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void builders(Morphium m) throws Exception {
        try (m) {
            docs(m);
            Expr in = Expr.field("sint");
            check(m, COLL, 42, Expr.convert(in, Expr.string("int")).toQueryObject());
            check(m, COLL, 101, Expr.convert(Expr.string("101"), Expr.string("int"), null, null, null, null, null).toQueryObject());
            assertEquals(5, Expr.convert(Expr.string("101"), Expr.string("int"), null, null, Expr.intExpr(2), null, null).evaluate(Map.of()));
            check(m, COLL, 83886080, Expr.convert(Expr.field("bin4"), Expr.string("int"), null, null, null, null, Expr.string("big")).toQueryObject());
            check(m, COLL, "010203",
                  Expr.convert(Expr.field("bin3"), Expr.string("string"), null, null, null, Expr.string("hex"), null).toQueryObject());
            assertEquals(42, Expr.toInt(in).evaluate(Map.of("sint", "42")));
            assertEquals(ID, Expr.toUUID(Expr.string(ID.toString())).evaluate(Map.of()));
            assertEquals(List.of(1), Expr.toArray(Expr.string("[1]")).evaluate(Map.of()));
            assertEquals(Map.of("a", 1), Expr.toObject(Expr.string("{\"a\": 1}")).evaluate(Map.of()));
            assertEquals("abc", Expr.parse(op("$toString", "$s")).evaluate(Map.of("s", "abc")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void shortForms(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, true, op("$toBool", "$sempty"));
            check(m, COLL, false, op("$toBool", 0));
            check(m, COLL, new Date(1798712430000L), op("$toDate", "$sdate"));
            refused(m, COLL, 241, op("$toDate", "$i"));
            check(m, COLL, dec("2.7"), op("$toDecimal", "$dec"));
            check(m, COLL, dec("42"), op("$toDecimal", "$sint"));
            check(m, COLL, 1.5, op("$toDouble", "$sdbl"));
            refused(m, COLL, 241, op("$toDouble", "$oid"));
            check(m, COLL, 42, op("$toInt", "$sint"));
            refused(m, COLL, 241, op("$toInt", "$sdbl"));
            refused(m, COLL, 241, op("$toInt", "$l"));
            check(m, COLL, 5L, op("$toLong", "$i"));
            check(m, COLL, new MorphiumId(OID), op("$toObjectId", "$soid"));
            refused(m, COLL, 241, op("$toObjectId", "$sint"));
            check(m, COLL, "AQID", op("$toString", "$bin3"));
            check(m, COLL, ID.toString(), op("$toString", "$uuid"));
            check(m, COLL, "1e+20", op("$toString", "$big"));
            check(m, COLL, "[1,2]", op("$toString", "$arr"));

            for (String o : List.of("$toBool", "$toDate", "$toDecimal", "$toDouble", "$toInt", "$toLong", "$toObjectId", "$toString")) {
                check(m, COLL, null, op(o, "$nope"));
            }

            requireMongo(m, 8, 3);
            check(m, COLL, ID, op("$toUUID", "$suuid"));
            check(m, COLL, ID, op("$toUUID", "$uuid"));
            check(m, COLL, new Binary((byte) 4, b64("BQAAAA==")), op("$toUUID", "$i"));
            refused(m, COLL, 241, op("$toUUID", "$sint"));
            refused(m, COLL, 241, op("$toUUID", "$bin3"));
            check(m, COLL, list(1, "a"), op("$toArray", "$sarr"));
            check(m, COLL, doc("a", 1), op("$toObject", "$sobj"));
            refused(m, COLL, 241, op("$toArray", "$sobj"));
            check(m, COLL, null, op("$toUUID", "$nope"));
            check(m, COLL, null, op("$toArray", "$nope"));
            check(m, COLL, null, op("$toObject", "$nope"));
        }
    }
}
