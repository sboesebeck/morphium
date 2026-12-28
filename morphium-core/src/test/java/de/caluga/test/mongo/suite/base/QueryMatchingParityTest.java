package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * GH-401: $type, array operands, regular expressions on dotted paths and the $bits operators. Every expectation is the
 * answer of MongoDB 9.
 */
@Tag("core")
public class QueryMatchingParityTest extends MultiDriverTestBase {

    private static final String COLL = "query_matching_parity";

    private interface Command<T> {
        T run(MongoConnection con) throws Exception;
    }

    private static <T> T with(Morphium m, Command<T> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    /** the values get the ids 1, 2, ...; MISSING stands for a document without the field */
    private static final Object MISSING = new Object();

    private static void fill(Morphium m, Map<String, Object> index, Object... values) throws Exception {
        with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).execute());

        if (index != null) {
            with(m, con -> new CreateIndexesCommand(con).addIndex(index, Doc.of("name", "idx")).setDb(m.getDatabase()).setColl(COLL).execute());
        }

        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < values.length; i++) {
            docs.add(values[i] == MISSING ? Doc.of("_id", i + 1) : Doc.of("_id", i + 1, "f", values[i]));
        }

        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setDocuments(docs).execute());
    }

    private static List<Integer> find(Morphium m, Map<String, Object> filter) throws Exception {
        return with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(COLL).setFilter(filter).execute())
               .stream().map(d -> ((Number) d.get("_id")).intValue()).sorted().collect(Collectors.toList());
    }

    private static void check(Morphium m, String key, Object condition, Integer... ids) throws Exception {
        assertEquals(Arrays.asList(ids), find(m, Doc.of(key, condition)), key + " " + condition);
    }

    private static void refused(Morphium m, int code, Map<String, Object> filter) {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> find(m, filter), filter.toString());
        assertEquals(code, ((Number) e.getMongoCode()).intValue(), filter + ": " + e.getMessage());
    }

    private static Map<String, Object> op(String operator, Object operand) {
        return Doc.of(operator, operand);
    }

    private static List<Object> list(Object... v) {
        return Arrays.asList(v);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arrayOperandsCompareTheWholeArrayAndThenTheElements(Morphium m) throws Exception {
        try (m) {
            for (Map<String, Object> index : Arrays.<Map<String, Object>>asList(null, Doc.of("f", 1))) {
                fill(m, index, list(1, 2), list(list(1, 2), 3), 1, list(2, 1), list(), list(list()), null, MISSING, list(list(1, 3)), list((Object) null), list(1),
                     Doc.of("a", list(1, 2)), list(Doc.of("a", list(1, 2))), list(list(1, 2)));
                check(m, "f", op("$eq", list(1, 2)), 1, 2, 14);
                check(m, "f", list(1, 2), 1, 2, 14);
                check(m, "f", list(1L, 2.0), 1, 2, 14);
                check(m, "f", op("$eq", list()), 5, 6);
                check(m, "f", list(), 5, 6);
                check(m, "f", op("$eq", list(1)), 11);
                check(m, "f", op("$eq", list(list(1, 2))), 14);
                check(m, "f", op("$ne", list(1, 2)), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13);
                check(m, "f", op("$ne", list()), 1, 2, 3, 4, 7, 8, 9, 10, 11, 12, 13, 14);
                check(m, "f", op("$gt", list(1, 2)), 2, 4, 6, 9, 13, 14);
                check(m, "f", op("$gt", list()), 1, 2, 4, 6, 9, 10, 11, 13, 14);
                check(m, "f", op("$gt", list(list(1, 2))), 2, 9);
                check(m, "f", op("$gte", list(1, 2)), 1, 2, 4, 6, 9, 13, 14);
                check(m, "f", op("$gte", list()), 1, 2, 4, 5, 6, 9, 10, 11, 13, 14);
                check(m, "f", op("$lt", list(1, 2)), 5, 6, 10, 11);
                check(m, "f", op("$lt", list()));
                check(m, "f", op("$lte", list(1, 2)), 1, 2, 5, 6, 10, 11, 14);
                check(m, "f", op("$lte", list()), 5, 6);
                check(m, "f", op("$in", list(list(1, 2))), 1, 2, 14);
                check(m, "f", op("$nin", list(list(1, 2))), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13);
                check(m, "f", op("$in", list(list())), 5, 6);
                check(m, "f", op("$in", list(list(1, 2), 1)), 1, 2, 3, 4, 11, 14);
                check(m, "f", op("$in", list(list(1), null)), 7, 8, 10, 11);
                check(m, "f", op("$nin", list(list(1), null)), 1, 2, 3, 4, 5, 6, 9, 12, 13, 14);
                check(m, "f", op("$not", op("$eq", list(1, 2))), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13);
                check(m, "f", op("$not", op("$gt", list(1, 2))), 1, 3, 5, 7, 8, 10, 11, 12);
                check(m, "f", op("$all", list(list(1, 2))), 1, 2, 14);
                check(m, "f", op("$all", list(1, 2)), 1, 4);
                check(m, "f", op("$elemMatch", op("$eq", list(1, 2))), 2, 14);
                check(m, "f.a", list(1, 2), 12, 13);
                check(m, "f.a", op("$eq", list(1, 2)), 12, 13);
                check(m, "f.a", op("$gt", list(1, 1)), 12, 13);
                check(m, "f.a", op("$in", list(list(1, 2))), 12, 13);
                check(m, "f.0", op("$eq", list(1, 2)), 2, 14);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void regexAndOperatorsTraverseArraysOnADottedPath(Morphium m) throws Exception {
        try (m) {
            for (Map<String, Object> index : Arrays.<Map<String, Object>>asList(null, Doc.of("f.a", 1))) {
                fill(m, index, list(Doc.of("a", "foo"), Doc.of("a", "bar")), Doc.of("a", "foo"), list(Doc.of("a", list("x", "foo"))), list("foo"),
                     Doc.of("a", list(Doc.of("b", "foo"))), list(list(Doc.of("a", "foo"))), Doc.of("a", list(list("foo"))), Doc.of("0", Doc.of("a", "foo")), "foo",
                     list(list("foo")));
                Pattern foo = Pattern.compile("^foo");
                Map<String, List<Object>> expected = new java.util.LinkedHashMap<>();
                expected.put("f", list(4, 9));
                expected.put("f.a", list(1, 2, 3));
                expected.put("f.0", list(4));
                expected.put("f.0.a", list(1, 3, 6, 8));
                expected.put("f.a.0", list());
                expected.put("f.a.b", list(5));
                expected.put("f.1.a", list());

                for (Map.Entry<String, List<Object>> e : expected.entrySet()) {
                    String key = e.getKey();
                    List<Integer> yes = e.getValue().stream().map(i -> (Integer) i).collect(Collectors.toList());
                    List<Integer> no = new ArrayList<>(List.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10));
                    no.removeAll(yes);
                    assertEquals(yes, find(m, Doc.of(key, "foo")), "literal " + key);
                    assertEquals(yes, find(m, Doc.of(key, foo)), "pattern " + key);
                    assertEquals(yes, find(m, Doc.of(key, op("$regex", "^foo"))), "$regex " + key);
                    assertEquals(yes, find(m, Doc.of(key, op("$eq", "foo"))), "$eq " + key);
                    assertEquals(yes, find(m, Doc.of(key, op("$in", list("foo", "zz")))), "$in " + key);
                    assertEquals(yes, find(m, Doc.of(key, op("$in", list(foo)))), "$in pattern " + key);
                    assertEquals(no, find(m, Doc.of(key, op("$ne", "foo"))), "$ne " + key);
                    assertEquals(no, find(m, Doc.of(key, op("$not", foo))), "$not " + key);
                    assertEquals(no, find(m, Doc.of(key, op("$nin", list(foo)))), "$nin pattern " + key);
                    assertEquals(no, find(m, Doc.of(key, op("$nin", list("foo")))), "$nin " + key);
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void type(Morphium m) throws Exception {
        try (m) {
            fill(m, null, 1, 1.5, "s", list(1, "x"), list(), list(list(1)), Doc.of("a", 1), null, MISSING, 2L, new Decimal128(3));
            check(m, "f", op("$type", "number"), 1, 2, 4, 10, 11);
            check(m, "f", op("$type", "array"), 4, 5, 6);
            check(m, "f", op("$type", 4), 4, 5, 6);
            check(m, "f", op("$type", list("array")), 4, 5, 6);
            check(m, "f", op("$type", list(4, "string")), 3, 4, 5, 6);
            check(m, "f", op("$type", "string"), 3, 4);
            check(m, "f", op("$type", 16.0), 1, 4);
            check(m, "f", op("$type", -1));
            check(m, "f", op("$type", 127));
            check(m, "f", op("$type", "null"), 8);
            check(m, "f.a", op("$type", "array"));
            check(m, "f", op("$not", op("$type", "array")), 1, 2, 3, 7, 8, 9, 10, 11);
            check(m, "f", op("$elemMatch", op("$type", "array")), 6);

            for (Object bad : list(1.5, 0, 20, 255, 99, "Number", "", "bogus", list(1, "bogus"))) {
                refused(m, 2, Doc.of("f", op("$type", bad)));
                refused(m, 2, Doc.of("nothing", op("$type", bad)));
            }

            for (Object bad : list(true, null, Doc.of(), list((Object) null))) {
                refused(m, 14, Doc.of("f", op("$type", bad)));
            }

            refused(m, 9, Doc.of("f", op("$type", list())));
            refused(m, 2, Doc.of("f", op("$elemMatch", op("$type", "bogus"))));

            // on a collection that does not exist, too
            with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).execute());
            refused(m, 2, Doc.of("f", op("$type", "bogus")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void bits(Morphium m) throws Exception {
        try (m) {
            fill(m, null, 5, list(5, "x"), "s", new byte[] {5}, 2.0, 2.5, -1, list("x"), new Decimal128(5), 5L, new byte[] {0, 1}, new Decimal128(new BigDecimal("5.5")),
                 new Decimal128(-1), -2.0, 1e30, Long.MIN_VALUE, list(list(5)), 0, new Decimal128(new BigDecimal("1E30")), 9.3e18, null);

            for (Object mask : list(5, 5L, 5.0, new Decimal128(5), list(0, 2), new byte[] {5})) {
                check(m, "f", op("$bitsAllSet", mask), 1, 2, 4, 7, 9, 10, 13);
                check(m, "f", op("$bitsAllClear", mask), 5, 11, 16, 18);
                check(m, "f", op("$bitsAnySet", mask), 1, 2, 4, 7, 9, 10, 13, 14);
                check(m, "f", op("$bitsAnyClear", mask), 5, 11, 14, 16, 18);
            }

            for (Object mask : list(0, list())) {
                check(m, "f", op("$bitsAllSet", mask), 1, 2, 4, 5, 7, 9, 10, 11, 13, 14, 16, 18);
                check(m, "f", op("$bitsAllClear", mask), 1, 2, 4, 5, 7, 9, 10, 11, 13, 14, 16, 18);
                check(m, "f", op("$bitsAnySet", mask));
                check(m, "f", op("$bitsAnyClear", mask));
            }

            for (Object mask : list(list(63), list(64), list(200))) {
                check(m, "f", op("$bitsAllSet", mask), 7, 13, 14, 16);
                check(m, "f", op("$bitsAllClear", mask), 1, 2, 4, 5, 9, 10, 11, 18);
                check(m, "f", op("$bitsAnySet", mask), 7, 13, 14, 16);
                check(m, "f", op("$bitsAnyClear", mask), 1, 2, 4, 5, 9, 10, 11, 18);
            }

            for (Object mask : list(list(8), new byte[] {0, 1})) {
                check(m, "f", op("$bitsAllSet", mask), 7, 11, 13, 14);
                check(m, "f", op("$bitsAllClear", mask), 1, 2, 4, 5, 9, 10, 16, 18);
            }

            check(m, "f", op("$bitsAllSet", Long.MAX_VALUE), 7, 13);
            check(m, "f", op("$bitsAllClear", Long.MAX_VALUE), 16, 18);
            check(m, "f", op("$not", op("$bitsAllSet", 5)), 3, 5, 6, 8, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21);

            for (String operator : List.of("$bitsAllSet", "$bitsAllClear", "$bitsAnySet", "$bitsAnyClear")) {
                refused(m, 9, Doc.of("f", op(operator, -1)));
                refused(m, 9, Doc.of("f", op(operator, 5.5)));

                for (Object bad : list("5", list(-1), list(1.5), list("a"), null, Doc.of(), list(2147483648L))) {
                    refused(m, 2, Doc.of("f", op(operator, bad)));
                }
            }

            with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).execute());
            refused(m, 9, Doc.of("f", op("$bitsAllSet", -1)));
        }
    }
}
