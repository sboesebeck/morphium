package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** MOR-156: what a regular expression and a range over arrays match. Every expectation is what mongod 9.0 answers. */
@Tag("core")
@SuppressWarnings("unchecked")
public class RegexParityTest extends MultiDriverTestBase {

    private static final String COLL = "regex_parity";
    private static final Pattern AB_I = Pattern.compile("ab", Pattern.CASE_INSENSITIVE);
    private static final Pattern AB = Pattern.compile("ab");

    private static void fill(Morphium m, List<Map<String, Object>> docs) throws Exception {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        InsertMongoCommand insert = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setDocuments(docs);

        try {
            insert.execute();
        } finally {
            insert.releaseConnection();
        }
    }

    private static List<Object> ids(Morphium m, Map<String, Object> filter) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setFilter(filter).setSort(Doc.of("_id", 1));

        try {
            return find.execute().stream().map(d -> d.get("_id")).collect(Collectors.toList());
        } finally {
            find.releaseConnection();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aRegexMatchesStringsAndTheSameStoredRegex(Morphium m) throws Exception {
        fill(m, List.of(Doc.of("_id", 1, "v", AB_I), Doc.of("_id", 2, "v", "xab"), Doc.of("_id", 3, "v", "AB"), Doc.of("_id", 4, "v", 3),
                Doc.of("_id", 5, "v", true), Doc.of("_id", 6, "v", AB), Doc.of("_id", 7, "v", List.of(AB_I)), Doc.of("_id", 8, "v", new Date(0)),
                Doc.of("_id", 9, "v", Doc.of("p", "ab"))));
        Map<Map<String, Object>, List<Integer>> rows = new LinkedHashMap<>();
        rows.put(Doc.of("v", AB_I), List.of(1, 2, 3, 7));
        rows.put(Doc.of("v", Doc.of("$regex", "ab", "$options", "i")), List.of(1, 2, 3, 7));
        rows.put(Doc.of("v", Doc.of("$regex", "ab")), List.of(2, 6));
        rows.put(Doc.of("v", Doc.of("$not", Doc.of("$regex", "ab"))), List.of(1, 3, 4, 5, 7, 8, 9));
        rows.put(Doc.of("v", Doc.of("$in", List.of(AB))), List.of(2, 6));
        rows.put(Doc.of("v", Doc.of("$nin", List.of(AB))), List.of(1, 3, 4, 5, 7, 8, 9));
        rows.put(Doc.of("v", Doc.of("$all", List.of(AB_I))), List.of(1, 2, 3, 7));
        rows.put(Doc.of("v", Doc.of("$eq", AB_I)), List.of(1, 7));
        rows.put(Doc.of("v", Doc.of("$in", List.of(3, AB_I))), List.of(1, 2, 3, 4, 7));
        rows.put(Doc.of("v", Doc.of("$regex", "3")), List.of());
        rows.put(Doc.of("v", Doc.of("$regex", "true|1970")), List.of());
        rows.put(Doc.of("v.p", Doc.of("$regex", "a")), List.of(9));
        rows.put(Doc.of("v", Doc.of("$elemMatch", Doc.of("$regex", "ab", "$options", "i"))), List.of(7));

        for (var row : rows.entrySet()) {
            assertEquals(row.getValue(), ids(m, row.getKey()), row.getKey().toString());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void refusedRegexForms(Morphium m) throws Exception {
        fill(m, List.of(Doc.of("_id", 1, "v", "a")));

        for (String op : List.of("$gt", "$gte", "$lt", "$lte")) {
            assertEquals(2, code(m, Doc.of("find", COLL, "filter", Doc.of("v", Doc.of(op, AB)))), op);
            assertEquals(2, code(m, Doc.of("find", "regex_parity_missing", "filter", Doc.of("v", Doc.of("$not", Doc.of(op, AB))))), op);
        }

        assertEquals("ok", code(m, Doc.of("find", COLL, "filter", Doc.of("v", Doc.of("$gt", List.of(AB))))));

        for (String op : List.of("$regexMatch", "$regexFind", "$regexFindAll")) {
            for (String options : List.of("i", "")) {
                Map<String, Object> call = Doc.of(op, Doc.of("input", "$v", "regex", AB_I, "options", options));
                assertEquals(51107, code(m, Doc.of("find", "regex_parity_missing", "filter", Doc.of("$expr", call))), op);
                assertEquals(51107, code(m, Doc.of("aggregate", COLL, "pipeline", List.of(Doc.of("$project", Doc.of("x", call))), "cursor", Doc.of())), op);
            }
        }
    }

    private static Object code(Morphium m, Map<String, Object> command) {
        Map<String, Object> answer = CollectionValidatorTest.run(m, m.getDatabase(), command);
        return answer.get("ok") instanceof Number n && n.doubleValue() == 0 ? answer.get("code") : "ok";
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rangesOverWholeArrays(Morphium m) throws Exception {
        fill(m, List.of(Doc.of("_id", 1, "v", List.of(1, 2)), Doc.of("_id", 2, "v", List.of(3)), Doc.of("_id", 3, "v", 5),
                Doc.of("_id", 4, "v", List.of()), Doc.of("_id", 5, "v", List.of(List.of(1, 3)))));
        Map<Map<String, Object>, List<Integer>> rows = new LinkedHashMap<>();
        rows.put(Doc.of("v", Doc.of("$gt", List.of(1, 2))), List.of(2, 5));
        rows.put(Doc.of("v", Doc.of("$gte", List.of(1, 2))), List.of(1, 2, 5));
        rows.put(Doc.of("v", Doc.of("$lt", List.of(1, 2))), List.of(4));
        rows.put(Doc.of("v", Doc.of("$lte", Arrays.asList(1, 2))), List.of(1, 4));

        for (var row : rows.entrySet()) {
            assertEquals(row.getValue(), ids(m, row.getKey()), row.getKey().toString());
        }
    }
}
