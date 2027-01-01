package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * #584, #697: a filter that mongod refuses is refused with the same code, by every command that takes one and also when the collection does not exist. Every expectation is
 * what mongod 9.0 answers.
 */
@Tag("core")
@SuppressWarnings("unchecked")
public class FilterRefusalParityTest extends MultiDriverTestBase {

    private static final String COLL = "filter_refusal_parity";
    private static final String MISSING = "filter_refusal_parity_missing";

    private record Case(String name, Map<String, Object> filter, Object expected) {
    }

    private static Case c(Object expected, String name, Map<String, Object> filter) {
        return new Case(name, filter, expected);
    }

    private static Map<String, Object> a(Object condition) {
        return Doc.of("a", condition);
    }

    private static Map<String, Object> a(String op, Object operand) {
        return Doc.of("a", Doc.of(op, operand));
    }

    /** the answer of a command in short: "ok", or the code of the refusal of the command or of its first statement */
    private static String outcome(Morphium m, Map<String, Object> command) {
        Map<String, Object> answer = CollectionValidatorTest.run(m, m.getDatabase(), command);

        if (answer.get("writeErrors") instanceof List<?> errors && !errors.isEmpty()) {
            return String.valueOf(((Map<String, Object>) errors.get(0)).get("code"));
        }

        Object ok = answer.get("ok");
        return ok instanceof Number n && n.doubleValue() == 0 ? String.valueOf(answer.get("code")) : "ok";
    }

    private static int found(Morphium m, Map<String, Object> filter) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setFilter(filter);

        try {
            return find.execute().size();
        } finally {
            find.releaseConnection();
        }
    }

    private static List<Case> cases() {
        Map<String, Object> text = Doc.of("$text", Doc.of("$search", "x"));
        return List.of(
                c("ok", "$comment", Doc.of("$comment", "x")),
                c("ok", "$comment with a number", Doc.of("$comment", 5, "a", 1)),
                c("ok", "$comment in $and", Doc.of("$and", List.of(Doc.of("$comment", "x")))),
                c(2, "$comment on a field", a("$comment", "x")),
                c(2, "unknown operator", a("$foo", 1)),
                c(2, "unknown top level operator", Doc.of("$foo", 1)),
                c(2, "$rand", Doc.of("$rand", Doc.of())),
                c(2, "$not at the top", Doc.of("$not", a(1))),
                c(2, "$in at the top", Doc.of("$in", List.of(1))),
                c(2, "nested in $or and $and", Doc.of("$or", List.of(a(1), Doc.of("$and", List.of(a("$foo", 1)))))),
                c(2, "_id with an unknown operator", Doc.of("_id", Doc.of("$foo", 1))),
                c(2, "_id with $in without a list", Doc.of("_id", Doc.of("$in", 5))),
                c(2, "$and without a list", Doc.of("$and", 1)),
                c(2, "$or empty", Doc.of("$or", List.of())),
                c(2, "$nor with a value", Doc.of("$nor", List.of(1))),
                c("ok", "a plain key first makes a document", a(Doc.of("x", 1, "$foo", 1))),
                c(2, "an operator first makes operators", a(Doc.of("$gt", 1, "x", 1))),
                c("ok", "a DBRef", a(Doc.of("$ref", "x", "$id", 1))),
                c("ok", "a DBRef in $in", a("$in", List.of(Doc.of("$ref", "x", "$id", 1)))),
                c(2, "$ref alone on a field", a("$ref", "x")),
                c("ok", "$ref at the top", Doc.of("$ref", "x")),
                c("ok", "$id at the top", Doc.of("$id", 1)),
                c(2, "$in with an operator", a("$in", List.of(Doc.of("$gt", 1)))),
                c(2, "$nin with an operator", a("$nin", List.of(Doc.of("$gt", 1)))),
                c("ok", "$in with a document", a("$in", List.of(Doc.of("b", 1, "$gt", 1)))),
                c("ok", "$eq with an operator document", a("$eq", Doc.of("$gt", 1))),
                c(2, "$ne with a regex", a("$ne", Pattern.compile("x"))),
                c(2, "$all without a list", a("$all", 1)),
                c(2, "$all with an operator", a("$all", List.of(Doc.of("$gt", 1)))),
                c(2, "$all mixed", a("$all", List.of(Doc.of("$elemMatch", Doc.of("b", 1)), 2))),
                c(2, "$all with a bad $elemMatch", a("$all", List.of(Doc.of("$elemMatch", Doc.of("$foo", 1))))),
                c(2, "$options alone", a(Doc.of("$options", "i", "$gt", 1))),
                c(2, "$options that is no string", a(Doc.of("$regex", "x", "$options", 1))),
                c(2, "$regex that is no string", a("$regex", 5)),
                c(51075, "options twice", a(Doc.of("$regex", Pattern.compile("x", Pattern.CASE_INSENSITIVE), "$options", "i"))),
                c("ok", "$options for a Pattern without flags", a(Doc.of("$regex", Pattern.compile("x"), "$options", "i"))),
                c(51108, "unknown regex option", a(Doc.of("$regex", "x", "$options", "q"))),
                c(51091, "broken regex", a("$regex", "(")),
                c(2, "$size with a fraction", a("$size", 1.5)),
                c(2, "$size too big", a("$size", 1099511627776L)),
                c(2, "$size with a string", a("$size", "1")),
                c("ok", "$size -0", a("$size", -0.0)),
                c(2, "$mod without a list", a("$mod", 5)),
                c(2, "$mod with three values", a("$mod", List.of(1, 2, 3))),
                c(2, "$mod with a string", a("$mod", List.of("a", 1))),
                c(2, "$mod by 0.5", a("$mod", List.of(0.5, 0))),
                c(2, "$mod NaN", a("$mod", List.of(Double.NaN, 0))),
                c(2, "$mod infinite remainder", a("$mod", List.of(2, Double.POSITIVE_INFINITY))),
                c(9, "$type with an empty list", a("$type", List.of())),
                c(2, "$type with a fraction", a("$type", 1.5)),
                c("ok", "$type number", a("$type", "number")),
                c(2, "$type unknown", a("$type", "missing")),
                c("ok", "$exists with a document", a("$exists", Doc.of())),
                c(2, "$not with a value", a("$not", 5)),
                c(2, "$not empty", a("$not", Doc.of())),
                c(2, "$not of a plain document", a("$not", Doc.of("b", 1))),
                c("ok", "$not $not", a("$not", Doc.of("$not", Doc.of("$gt", 1)))),
                c("ok", "$not $regex", a("$not", Doc.of("$regex", "x"))),
                c(2, "$elemMatch with a value", a("$elemMatch", 5)),
                c("ok", "$elemMatch empty", a("$elemMatch", Doc.of())),
                c(2, "$elemMatch unknown operator", a("$elemMatch", Doc.of("$foo", 1))),
                c(2, "$elemMatch operator and field", a("$elemMatch", Doc.of("$gt", 1, "b", 1))),
                c(2, "$elemMatch $not $and", a("$elemMatch", Doc.of("$not", Doc.of("$gt", 1), "$and", List.of(a(1))))),
                c(2, "$where in $elemMatch", a("$elemMatch", Doc.of("$where", "1"))),
                c(2, "$where on a field", a("$where", "1")),
                c(2, "$where with a document", Doc.of("$where", Doc.of())),
                c(2, "$expr in $elemMatch", a("$elemMatch", Doc.of("$expr", Doc.of("$eq", List.of(1, 1))))),
                c("ok", "$jsonSchema in $elemMatch", a("$elemMatch", Doc.of("$jsonSchema", Doc.of()))),
                c(168, "$expr unknown operator", Doc.of("$expr", Doc.of("$foo", 1))),
                c(16020, "$expr arity", Doc.of("$expr", Doc.of("$eq", List.of(1)))),
                c(17276, "$expr undefined variable", Doc.of("$expr", "$$zz")),
                c(15983, "$expr two operators", Doc.of("$expr", Doc.of("$eq", List.of(1, 1), "b", 1))),
                c(14, "$jsonSchema that is no object", Doc.of("$jsonSchema", 5)),
                c(9, "$jsonSchema unknown keyword", Doc.of("$jsonSchema", Doc.of("foo", 1))),
                c("ok", "$alwaysTrue", Doc.of("$alwaysTrue", 1)),
                c("ok", "$alwaysFalse", Doc.of("$alwaysFalse", 1)),
                c(9, "$alwaysTrue 2", Doc.of("$alwaysTrue", 2)),
                c(2, "$geoWithin with a number", a("$geoWithin", 5)),
                c(2, "$geoIntersects empty", a("$geoIntersects", Doc.of())),
                c(2, "$near in $elemMatch", a("$elemMatch", Doc.of("b", Doc.of("$near", List.of(0, 0))))),
                c(2, "$near under $not", a("$not", Doc.of("$near", List.of(0, 0)))),
                c(2, "$text on a field", a("$not", text)),
                c(2, "$text in $elemMatch", a("$elemMatch", text)),
                c(2, "$text with a number", Doc.of("$text", 5)),
                c(4, "$text without $search", Doc.of("$text", Doc.of())),
                c(14, "$text $search number", Doc.of("$text", Doc.of("$search", 5))),
                c(2, "$text unknown field", Doc.of("$text", Doc.of("$search", "x", "$foo", 1))));
    }

    private void fill(Morphium m) {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 1, "a", List.of(Doc.of("b", 1)), "s", "x"))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void find(Morphium m) {
        fill(m);
        List<String> differences = new ArrayList<>();

        for (Case cs : cases()) {
            for (String coll : List.of(COLL, MISSING)) {
                String got = outcome(m, Doc.of("find", coll, "filter", cs.filter()));

                if (!got.equals(String.valueOf(cs.expected()))) {
                    differences.add(cs.name() + " on " + coll + ": " + got + " instead of " + cs.expected());
                }
            }
        }

        assertEquals(List.of(), differences);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everyEntryPointChecks(Morphium m) {
        fill(m);
        Map<String, Object> bad = a("$foo", 1);
        Map<String, String> got = new LinkedHashMap<>();
        Map<String, String> expected = new LinkedHashMap<>();

        for (String coll : List.of(COLL, MISSING)) {
            Map<String, Map<String, Object>> commands = new LinkedHashMap<>();
            commands.put("count", Doc.of("count", coll, "query", bad));
            commands.put("distinct", Doc.of("distinct", coll, "key", "a", "query", bad));
            commands.put("update", Doc.of("update", coll, "updates", List.of(Doc.of("q", bad, "u", Doc.of("$set", Doc.of("z", 1))))));
            commands.put("delete", Doc.of("delete", coll, "deletes", List.of(Doc.of("q", bad, "limit", 0))));
            commands.put("findAndModify", Doc.of("findAndModify", coll, "query", bad, "remove", true));
            commands.put("$match", aggregate(coll, Doc.of("$match", bad)));
            commands.put("$match behind another stage", aggregate(coll, Doc.of("$limit", 1), Doc.of("$match", bad)));
            commands.put("$lookup", aggregate(coll, Doc.of("$lookup", Doc.of("from", COLL, "pipeline", List.of(Doc.of("$match", bad)), "as", "j"))));
            commands.put("$facet", aggregate(coll, Doc.of("$facet", Doc.of("x", List.of(Doc.of("$match", bad))))));
            commands.put("$graphLookup", aggregate(coll, Doc.of("$graphLookup", Doc.of("from", COLL, "startWith", "$s", "connectFromField", "s",
                    "connectToField", "s", "as", "g", "restrictSearchWithMatch", bad))));
            commands.put("projection $elemMatch", Doc.of("find", coll, "projection", a("$elemMatch", Doc.of("b", Doc.of("$foo", 1)))));
            commands.put("arrayFilters", Doc.of("update", coll, "updates", List.of(Doc.of("q", Doc.of(), "u", Doc.of("$set", Doc.of("a.$[e].b", 2)),
                    "arrayFilters", List.of(Doc.of("e.b", Doc.of("$foo", 1)))))));
            commands.put("$pull", Doc.of("update", coll, "updates", List.of(Doc.of("q", Doc.of(), "u", Doc.of("$pull", a(Doc.of("b", Doc.of("$foo", 1))))))));
            commands.put("partial filter", Doc.of("createIndexes", coll, "indexes", List.of(Doc.of("key", Doc.of("s", 1), "name", "p", "partialFilterExpression", bad))));

            for (var e : commands.entrySet()) {
                got.put(e.getKey() + " " + coll, outcome(m, e.getValue()));
                expected.put(e.getKey() + " " + coll, "2");
            }
        }

        assertEquals(expected, got);
    }

    private static Map<String, Object> aggregate(String coll, Map<String, Object>... stages) {
        return Doc.of("aggregate", coll, "pipeline", List.of(stages), "cursor", Doc.of());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void textSearchNeedsATextIndex(Morphium m) throws Exception {
        fill(m);
        Map<String, Object> text = Doc.of("$text", Doc.of("$search", "x"));
        assertEquals("27", outcome(m, Doc.of("find", COLL, "filter", text)));
        assertEquals("27", outcome(m, Doc.of("find", COLL, "filter", Doc.of("$and", List.of(text)))));
        assertEquals("27", outcome(m, Doc.of("count", COLL, "query", text)));
        assertEquals("ok", outcome(m, Doc.of("count", MISSING, "query", text)));
        assertEquals("17313", outcome(m, aggregate(COLL, Doc.of("$limit", 1), Doc.of("$match", text))));
        assertEquals("ok", outcome(m, Doc.of("createIndexes", COLL, "indexes", List.of(Doc.of("key", Doc.of("s", "text"), "name", "t")))));
        assertEquals("2", outcome(m, Doc.of("find", COLL, "filter", Doc.of("$and", List.of(text, text)))));
        assertEquals("2", outcome(m, Doc.of("find", COLL, "filter", Doc.of("$nor", List.of(text)))));
        assertEquals(1, found(m, Doc.of("$and", List.of(text))));
        assertEquals(0, found(m, Doc.of("$text", Doc.of("$search", ""))));
        // count and distinct have their own path on PoppyDB
        Map<String, Object> counted = CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("count", COLL, "query", text));
        assertEquals(1, ((Number) counted.get("n")).intValue());
        assertEquals("ok", outcome(m, Doc.of("distinct", COLL, "key", "s", "query", text)));
    }
}
