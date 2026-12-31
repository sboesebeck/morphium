package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Collation;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.ListCollectionsCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.writer.MorphiumWriterImpl;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** #630: the validation rule of a collection is enforced on every write path, with the codes of mongod. The same test runs against mongod and PoppyDB. */
@Tag("core")
@SuppressWarnings("unchecked")
public class CollectionValidatorTest extends MultiDriverTestBase {

    private static final Doc RULE = Doc.of("a", Doc.of("$gte", 0));

    /** the answer of a command, also a refused one */
    static Map<String, Object> run(Morphium m, String db, Map<String, Object> command) {
        MongoConnection con = null;

        try {
            con = m.getDriver().getPrimaryConnection(null);
            GenericCommand cmd = new GenericCommand(con);
            cmd.setDb(db);
            cmd.setColl(String.valueOf(command.values().iterator().next()));
            Map<String, Object> data = new LinkedHashMap<>(command);
            data.put("$db", db);
            cmd.setCmdData(Doc.of(data));
            Map<String, Object> answer = con.readSingleAnswer(con.sendCommand(cmd));
            return answer == null ? Doc.of("ok", 1.0) : answer;
        } catch (MorphiumDriverException e) {
            return Doc.of("ok", 0.0, "code", e.getMongoCode(), "errmsg", e.getMessage(), "errInfo", e.getErrInfo());
        } catch (RuntimeException e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t instanceof MorphiumDriverException mde && mde.getMongoCode() != null) {
                    return Doc.of("ok", 0.0, "code", mde.getMongoCode(), "errmsg", mde.getMessage(), "errInfo", mde.getErrInfo());
                }
            }

            throw e;
        } finally {
            if (con != null) {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    private static Map<String, Object> run(Morphium m, Map<String, Object> command) {
        return run(m, m.getDatabase(), command);
    }

    /** the first error code of an answer: of the command, of a write error or of a bulkWrite result; 0 if there is none */
    static int codeOf(Map<String, Object> answer) {
        if (answer.get("writeErrors") instanceof List<?> errors && !errors.isEmpty()) {
            return ((Number) ((Map<String, Object>) errors.get(0)).get("code")).intValue();
        }

        if (answer.get("cursor") instanceof Map<?, ?> cursor && cursor.get("firstBatch") instanceof List<?> batch) {
            for (Object o : batch) {
                if (o instanceof Map<?, ?> r && r.get("code") instanceof Number n && r.get("idx") != null) {
                    return n.intValue();
                }
            }
        }

        return answer.get("code") instanceof Number n ? n.intValue() : 0;
    }

    private static Map<String, Object> errInfoOf(Map<String, Object> answer) {
        if (answer.get("writeErrors") instanceof List<?> errors && !errors.isEmpty()) {
            return (Map<String, Object>) ((Map<String, Object>) errors.get(0)).get("errInfo");
        }

        return (Map<String, Object>) answer.get("errInfo");
    }

    private static List<Map<String, Object>> docs(Morphium m, String coll) {
        MongoConnection con = null;

        try {
            con = m.getDriver().getPrimaryConnection(null);
            return new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(Doc.of()).setSort(Doc.of("_id", 1)).execute();
        } catch (MorphiumDriverException e) {
            throw new AssertionError(e);
        } finally {
            if (con != null) {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    private static Map<String, Object> optionsOf(Morphium m, String coll) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            var list = new ListCollectionsCommand(con).setDb(m.getDatabase()).setFilter(Doc.of("name", coll)).execute();
            return (Map<String, Object>) list.get(0).get("options");
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static String contents(Morphium m, String coll) {
        return docs(m, coll).stream().map(d -> d.get("_id") + ":" + d.get("a")).reduce("", (a, b) -> a + " " + b).trim();
    }

    private static void fresh(Morphium m, String coll, Map<String, Object> options) {
        run(m, Doc.of("drop", coll));
        Map<String, Object> create = Doc.of("create", coll);
        create.putAll(options);
        assertEquals(0, codeOf(run(m, create)));
    }

    private static void seeded(Morphium m, String coll) {
        fresh(m, coll, Doc.of("validator", RULE));
        run(m, Doc.of("createIndexes", coll, "indexes", List.of(Doc.of("key", Doc.of("a", 1), "name", "a_1", "unique", true))));
        assertEquals(0, codeOf(run(m, Doc.of("insert", coll, "documents", List.of(Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 2))))));
    }

    private static Map<String, Object> update(String coll, Object q, Object u, boolean multi, boolean upsert) {
        return Doc.of("update", coll, "updates", List.of(Doc.of("q", q, "u", u, "multi", multi, "upsert", upsert)));
    }

    private static Map<String, Object> bulk(Morphium m, String coll, Map<String, Object> op) {
        return run(m, "admin", Doc.of("bulkWrite", 1, "nsInfo", List.of(Doc.of("ns", m.getDatabase() + "." + coll)), "ops", List.of(op)));
    }

    private static Map<String, Object> merge(Morphium m, String target, Object whenMatched, List<Map<String, Object>> source) {
        run(m, Doc.of("drop", "v_src"));
        run(m, Doc.of("insert", "v_src", "documents", source));
        Map<String, Object> spec = Doc.of("into", target, "whenMatched", whenMatched, "whenNotMatched", "insert");
        return run(m, Doc.of("aggregate", "v_src", "pipeline", List.of(Doc.of("$merge", spec)), "cursor", Doc.of()));
    }

    /** T1: one row per write path. Every invalid write is refused with 121 and leaves collection and index alone, the valid one passes. */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyWritePathEnforcesTheRule(Morphium morphium) throws Exception {
        String c = "v_paths";
        Map<String, Function<Integer, Map<String, Object>>> paths = new LinkedHashMap<>();
        paths.put("insert ordered", a -> run(morphium, Doc.of("insert", c, "documents", List.of(Doc.of("_id", 9, "a", a)))));
        paths.put("insert unordered", a -> run(morphium, Doc.of("insert", c, "documents", List.of(Doc.of("_id", 9, "a", a)), "ordered", false)));
        paths.put("update operator", a -> run(morphium, update(c, Doc.of("_id", 1), Doc.of("$set", Doc.of("a", a)), false, false)));
        paths.put("replacement", a -> run(morphium, update(c, Doc.of("_id", 1), Doc.of("a", a), false, false)));
        paths.put("multi update", a -> run(morphium, update(c, Doc.of(), Doc.of("$mul", Doc.of("a", a < 0 ? -10 : 10)), true, false)));
        paths.put("upsert", a -> run(morphium, update(c, Doc.of("_id", 9), Doc.of("$set", Doc.of("a", a)), false, true)));
        paths.put("upsert replacement", a -> run(morphium, update(c, Doc.of("_id", 9), Doc.of("a", a), false, true)));
        paths.put("findAndModify update", a -> run(morphium, Doc.of("findAndModify", c, "query", Doc.of("_id", 1), "update", Doc.of("$set", Doc.of("a", a)))));
        paths.put("findAndModify replace", a -> run(morphium, Doc.of("findAndModify", c, "query", Doc.of("_id", 1), "update", Doc.of("a", a))));
        paths.put("findAndModify upsert", a -> run(morphium, Doc.of("findAndModify", c, "query", Doc.of("_id", 9), "update", Doc.of("$set", Doc.of("a", a)), "upsert", true)));
        paths.put("bulkWrite insert", a -> bulk(morphium, c, Doc.of("insert", 0, "document", Doc.of("_id", 9, "a", a))));
        paths.put("bulkWrite update", a -> bulk(morphium, c, Doc.of("update", 0, "filter", Doc.of("_id", 1), "updateMods", Doc.of("$set", Doc.of("a", a)))));
        paths.put("bulkWrite upsert", a -> bulk(morphium, c, Doc.of("update", 0, "filter", Doc.of("_id", 9), "updateMods", Doc.of("$set", Doc.of("a", a)), "upsert", true)));
        paths.put("$merge insert", a -> merge(morphium, c, "merge", List.of(Doc.of("_id", 9, "a", a))));
        paths.put("$merge merge", a -> merge(morphium, c, "merge", List.of(Doc.of("_id", 1, "a", a))));
        paths.put("$merge replace", a -> merge(morphium, c, "replace", List.of(Doc.of("_id", 1, "a", a))));
        paths.put("$merge pipeline", a -> merge(morphium, c, List.of(Doc.of("$set", Doc.of("a", "$$new.a"))), List.of(Doc.of("_id", 1, "a", a))));

        try (morphium) {
            for (var path : paths.entrySet()) {
                seeded(morphium, c);
                String before = contents(morphium, c);
                Map<String, Object> refused = path.getValue().apply(-5);
                assertEquals(121, codeOf(refused), path.getKey() + ": " + refused);
                assertEquals(before, contents(morphium, c), path.getKey());
                assertEquals(0, ((Number) run(morphium, Doc.of("count", c, "query", Doc.of("a", -5))).get("n")).intValue(), path.getKey());
                Map<String, Object> passed = path.getValue().apply(path.getKey().contains("multi") ? 1 : 7);
                assertEquals(0, codeOf(passed), path.getKey() + ": " + passed);
                org.junit.jupiter.api.Assertions.assertNotEquals(before, contents(morphium, c), path.getKey());
            }

            // $out replaces the target: with one bad row the old content stays
            seeded(morphium, c);
            run(morphium, Doc.of("drop", "v_src"));
            run(morphium, Doc.of("insert", "v_src", "documents", List.of(Doc.of("_id", 7, "a", 7), Doc.of("_id", 8, "a", -1))));
            Map<String, Object> out = Doc.of("aggregate", "v_src", "pipeline", List.of(Doc.of("$out", c)), "cursor", Doc.of());
            assertEquals(121, codeOf(run(morphium, out)));
            assertEquals("1:1 2:2", contents(morphium, c));
            run(morphium, Doc.of("delete", "v_src", "deletes", List.of(Doc.of("q", Doc.of("_id", 8), "limit", 1))));
            assertEquals(0, codeOf(run(morphium, out)));
            assertEquals("7:7", contents(morphium, c));
            assertEquals(121, codeOf(run(morphium, Doc.of("insert", c, "documents", List.of(Doc.of("_id", 9, "a", -1))))), "$out keeps the rule");

            // $merge writes the valid documents, also those after an invalid one, and then fails
            seeded(morphium, c);
            assertEquals(121, codeOf(merge(morphium, c, "merge", List.of(Doc.of("_id", 5, "a", 5), Doc.of("_id", 6, "a", -1), Doc.of("_id", 7, "a", 7)))));
            assertEquals("1:1 2:2 5:5 7:7", contents(morphium, c));
        }
    }

    /** T2 */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void levelsAndActions(Morphium morphium) throws Exception {
        try (morphium) {
            for (String level : new String[] {"strict", "moderate", "off", "constraint"}) {
                for (String action : new String[] {"error", "warn", "errorAndLog"}) {
                    String what = level + "/" + action;
                    String c = "v_" + level + "_" + action;
                    run(morphium, Doc.of("drop", c));
                    Map<String, Object> created = run(morphium, Doc.of("create", c, "validator", RULE, "validationLevel", level, "validationAction", action));

                    if (level.equals("constraint") && action.equals("warn")) {
                        assertEquals(2, codeOf(created), what);
                        continue;
                    }

                    assertEquals(0, codeOf(created), what);
                    int expected = level.equals("off") || action.equals("warn") ? 0 : 121;
                    assertEquals(expected, codeOf(run(morphium, Doc.of("insert", c, "documents", List.of(Doc.of("_id", 1, "a", -1))))), what);
                    assertEquals(0, codeOf(run(morphium, Doc.of("insert", c, "documents", List.of(Doc.of("_id", 2, "a", 1))))), what);
                    assertEquals(expected, codeOf(run(morphium, update(c, Doc.of("_id", 2), Doc.of("$set", Doc.of("a", -2)), false, false))), what);

                    // a legacy document: put in past the rule, not possible with constraint
                    Map<String, Object> bypass = Doc.of("insert", c, "documents", List.of(Doc.of("_id", 3, "a", -3)), "bypassDocumentValidation", true);
                    assertEquals(level.equals("constraint") ? 2 : 0, codeOf(run(morphium, bypass)), what);

                    if (!level.equals("constraint")) {
                        assertEquals(0, codeOf(run(morphium, update(c, Doc.of("_id", 3), Doc.of("$set", Doc.of("a", -3)), false, false))), what + " no-op");
                        int legacy = level.equals("strict") ? expected : 0;
                        assertEquals(legacy, codeOf(run(morphium, update(c, Doc.of("_id", 3), Doc.of("$set", Doc.of("x", 1)), false, false))), what + " legacy");
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void errorsCarryTheFailingDocument(Morphium morphium) throws Exception {
        try (morphium) {
            String c = "v_info";
            seeded(morphium, c);
            List<Map<String, Object>> answers = new ArrayList<>();
            // invalid and a duplicate of _id 1: mongod reports it as invalid
            answers.add(run(morphium, Doc.of("insert", c, "documents", List.of(Doc.of("_id", 1, "a", -1)))));
            answers.add(run(morphium, update(c, Doc.of("_id", 1), Doc.of("$set", Doc.of("a", -1)), false, false)));
            answers.add(run(morphium, Doc.of("findAndModify", c, "query", Doc.of("_id", 1), "update", Doc.of("$set", Doc.of("a", -1)))));
            answers.add(merge(morphium, c, "merge", List.of(Doc.of("_id", 1, "a", -1))));

            for (var answer : answers) {
                assertEquals(121, codeOf(answer), answer.toString());
                if (errInfoOf(answer) == null && answer.get("writeErrors") == null) {
                    continue;
                }


                assertEquals(1, ((Number) errInfoOf(answer).get("failingDocumentId")).intValue(), answer.toString());
                assertNotNull(errInfoOf(answer).get("details"), answer.toString());
            }

            // ordered stops at the first invalid one, unordered goes on
            for (boolean ordered : new boolean[] {true, false}) {
                seeded(morphium, c);
                Map<String, Object> answer = run(morphium, Doc.of("insert", c, "ordered", ordered, "documents",
                        List.of(Doc.of("_id", 3, "a", 3), Doc.of("_id", 4, "a", -1), Doc.of("_id", 5, "a", 5))));
                assertEquals(121, codeOf(answer));
                assertEquals(ordered ? "1:1 2:2 3:3" : "1:1 2:2 3:3 5:5", contents(morphium, c));
                assertEquals(ordered ? 1 : 2, ((Number) answer.get("n")).intValue());
            }
        }
    }

    /** T3 */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void bypassDocumentValidation(Morphium morphium) throws Exception {
        try (morphium) {
            String c = "v_bypass";
            seeded(morphium, c);
            Map<String, Object> insert = Doc.of("insert", c, "documents", List.of(Doc.of("_id", 3, "a", -3)), "bypassDocumentValidation", true);
            assertEquals(0, codeOf(run(morphium, insert)));
            Map<String, Object> update = update(c, Doc.of("_id", 1), Doc.of("$set", Doc.of("a", -4)), false, false);
            update.put("bypassDocumentValidation", true);
            assertEquals(0, codeOf(run(morphium, update)));
            assertEquals(0, codeOf(run(morphium, Doc.of("findAndModify", c, "query", Doc.of("_id", 2), "update", Doc.of("$set", Doc.of("a", -5)),
                    "bypassDocumentValidation", true))));
            assertEquals(0, codeOf(run(morphium, "admin", Doc.of("bulkWrite", 1, "nsInfo", List.of(Doc.of("ns", morphium.getDatabase() + "." + c)),
                    "ops", List.of(Doc.of("insert", 0, "document", Doc.of("_id", 4, "a", -6))), "bypassDocumentValidation", true))));
            run(morphium, Doc.of("drop", "v_src"));
            run(morphium, Doc.of("insert", "v_src", "documents", List.of(Doc.of("_id", 5, "a", -7))));
            assertEquals(0, codeOf(run(morphium, Doc.of("aggregate", "v_src", "pipeline", List.of(Doc.of("$merge", Doc.of("into", c))), "cursor", Doc.of(),
                    "bypassDocumentValidation", true))));
            assertEquals("1:-4 2:-5 3:-3 4:-6 5:-7", contents(morphium, c));
            // and the flag of one command does not stay
            assertEquals(121, codeOf(run(morphium, Doc.of("insert", c, "documents", List.of(Doc.of("_id", 6, "a", -8))))));
        }
    }

    /** T4: what create accepts and refuses, measured on mongod 9.0.4 */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void createChecksTheValidator(Morphium morphium) throws Exception {
        Map<String, Integer> cases = new LinkedHashMap<>();
        Map<String, Object> validators = new LinkedHashMap<>();
        java.util.function.BiConsumer<String, Object[]> add = (name, v) -> {
            validators.put(name, v[0]);
            cases.put(name, (Integer) v[1]);
        };
        Function<Map<String, Object>, Doc> schema = s -> Doc.of("$jsonSchema", s);
        Object[][] schemas = {
            {Doc.of(), 0}, {Doc.of("bsonType", List.of("string", "int")), 0}, {Doc.of("bsonType", "number"), 0}, {Doc.of("bsonType", 5), 14},
            {Doc.of("bsonType", List.of()), 9}, {Doc.of("bsonType", "boolean"), 2}, {Doc.of("bsonType", List.of("int", "int")), 9},
            {Doc.of("type", "integer"), 9}, {Doc.of("type", "date"), 2}, {Doc.of("type", "boolean"), 0}, {Doc.of("type", "object", "bsonType", "object"), 9},
            {Doc.of("required", "a"), 14}, {Doc.of("required", List.of()), 9}, {Doc.of("required", List.of(1)), 14}, {Doc.of("properties", 5), 14},
            {Doc.of("properties", Doc.of("a", 5)), 14}, {Doc.of("patternProperties", Doc.of("(", Doc.of())), 2}, {Doc.of("additionalProperties", "x"), 14},
            {Doc.of("minProperties", "1"), 9}, {Doc.of("minLength", -1), 9}, {Doc.of("items", 1), 14}, {Doc.of("items", List.of(1)), 14},
            {Doc.of("uniqueItems", "a"), 14}, {Doc.of("minimum", "1"), 14}, {Doc.of("exclusiveMaximum", true), 9},
            {Doc.of("minimum", 1, "exclusiveMinimum", 5), 14}, {Doc.of("multipleOf", 0), 9}, {Doc.of("pattern", 1), 14}, {Doc.of("enum", List.of()), 9},
            {Doc.of("enum", 1), 14}, {Doc.of("enum", List.of(1, 1)), 9}, {Doc.of("allOf", List.of()), 2}, {Doc.of("allOf", List.of(1)), 14},
            {Doc.of("not", 1), 14}, {Doc.of("title", 5), 14}, {Doc.of("const", 1), 9}, {Doc.of("if", Doc.of()), 9}, {Doc.of("contains", Doc.of()), 9},
            {Doc.of("$schema", "x"), 9}, {Doc.of("format", "email"), 9}, {Doc.of("foo", 1), 9}
        };

        for (int i = 0; i < schemas.length; i++) {
            add.accept("schema " + schemas[i][0], new Object[] {schema.apply((Map<String, Object>) schemas[i][0]), schemas[i][1]});
        }

        Object[][] queries = {
            {Doc.of("$jsonSchema", 5), 14}, {Doc.of("$nor", List.of()), 2}, {Doc.of("$or", 1), 2}, {Doc.of("$and", List.of(Doc.of("a", 1))), 0},
            {Doc.of("a", Doc.of("$mod", List.of(0, 0))), 2}, {Doc.of("a", Doc.of("$type", "foo")), 2}, {Doc.of("a", Doc.of("$type", List.of("int", 2))), 0},
            {Doc.of("a", Doc.of("$in", 1)), 2}, {Doc.of("a", Doc.of("$foo", 1)), 2}, {Doc.of("$foo", 1), 2}, {Doc.of("$not", Doc.of("a", 1)), 2},
            {Doc.of("a", Doc.of("$not", 1)), 2}, {Doc.of("a", Doc.of("$elemMatch", Doc.of("$foo", 1))), 2}, {Doc.of("$expr", Doc.of("$foo", 1)), 168},
            {Doc.of("$expr", "$$nope"), 17276}, {Doc.of("$expr", Doc.of("$gt", List.of("$a", 1))), 0}, {Doc.of("a", Doc.of("$regex", "(")), 51091},
            {Doc.of("$text", Doc.of("$search", "x")), 2}, {Doc.of("a", Doc.of("$near", List.of(0, 0))), 5626500}, {Doc.of("$where", "1"), 2},
            {Doc.of("a", Doc.of("$size", "x")), 2}, {Doc.of("a", Doc.of("$all", 1)), 2}, {Doc.of("a", Doc.of("$options", "i")), 2},
            {Doc.of("a", Doc.of("$jsonSchema", Doc.of())), 2}, {Doc.of("$comment", "x", "a", 1), 0}
        };

        for (Object[] q : queries) {
            add.accept("query " + q[0], q);
        }

        try (morphium) {
            int i = 0;

            for (var e : cases.entrySet()) {
                Map<String, Object> answer = run(morphium, Doc.of("create", "v_syntax" + i++, "validator", validators.get(e.getKey())));
                assertEquals(e.getValue().intValue(), codeOf(answer), e.getKey() + ": " + answer);
            }

            assertEquals(14, codeOf(run(morphium, Doc.of("create", "v_num", "validator", 5))));
            assertEquals(2, codeOf(run(morphium, Doc.of("create", "v_lvl", "validator", RULE, "validationLevel", "bogus"))));
            assertEquals(2, codeOf(run(morphium, Doc.of("create", "v_act", "validator", RULE, "validationAction", "bogus"))));
            assertEquals(72, codeOf(run(morphium, "admin", Doc.of("create", "v630_admin", "validator", RULE))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void schemaAndExpressionValidators(Morphium morphium) throws Exception {
        try (morphium) {
            fresh(morphium, "v_addl", Doc.of("validator", Doc.of("$jsonSchema", Doc.of("additionalProperties", false, "properties", Doc.of("a", Doc.of())))));
            // _id has to be listed like any other field
            Map<String, Object> answer = run(morphium, Doc.of("insert", "v_addl", "documents", List.of(Doc.of("_id", 1, "a", 1))));
            assertEquals(121, codeOf(answer), answer.toString());

            fresh(morphium, "v_types", Doc.of("validator", Doc.of("$jsonSchema", Doc.of("required", List.of("i", "d", "s", "b"), "properties",
                    Doc.of("i", Doc.of("bsonType", "objectId"), "d", Doc.of("bsonType", "date"), "s", Doc.of("bsonType", "string"),
                           "b", Doc.of("bsonType", "binData"))))));
            Doc good = Doc.of("i", new de.caluga.morphium.driver.MorphiumId(), "d", new java.util.Date(), "s", "x", "b", new byte[] {1});
            answer = run(morphium, Doc.of("insert", "v_types", "documents", List.of(good)));
            assertEquals(0, codeOf(answer), answer.toString());

            fresh(morphium, "v_expr", Doc.of("validator", Doc.of("$expr", "$a")));
            fresh(morphium, "v_conv", Doc.of("validator", Doc.of("$expr", Doc.of("$gt", List.of(Doc.of("$toInt", "$a"), 0)))));

            for (Object[] row : new Object[][] {{1, 0}, {0, 121}, {"", 0}}) {
                assertEquals(((Integer) row[1]).intValue(), codeOf(run(morphium, Doc.of("insert", "v_expr", "documents", List.of(Doc.of("a", row[0]))))),
                        "truthiness of " + row[0]);
            }

            assertEquals(121, codeOf(run(morphium, Doc.of("insert", "v_conv", "documents", List.of(Doc.of("a", "abc"))))), "an expression that fails");
        }
    }

    /** T6 */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theRuleLivesAsLongAsTheCollection(Morphium morphium) throws Exception {
        try (morphium) {
            String c = "v_life";
            Map<String, Object> invalid = Doc.of("insert", c, "documents", List.of(Doc.of("a", -1)));
            fresh(morphium, c, Doc.of("validator", RULE, "validationLevel", "strict", "validationAction", "error"));
            assertEquals(0, codeOf(run(morphium, Doc.of("create", c, "validator", RULE, "validationLevel", "strict", "validationAction", "error"))));
            assertEquals(48, codeOf(run(morphium, Doc.of("create", c))));
            assertEquals(48, codeOf(run(morphium, Doc.of("create", c, "validator", Doc.of("a", 1)))));
            run(morphium, Doc.of("insert", "v_plain", "documents", List.of(Doc.of("a", 1))));
            assertEquals(48, codeOf(run(morphium, Doc.of("create", "v_plain", "validator", RULE))));

            Map<String, Object> options = optionsOf(morphium, c);
            assertEquals(List.of("validator", "validationLevel", "validationAction"), new ArrayList<>(options.keySet()));

            run(morphium, Doc.of("drop", c));
            assertEquals(0, codeOf(run(morphium, invalid)));

            // rename takes the rule along, onto a plain target as well
            fresh(morphium, c, Doc.of("validator", RULE));
            run(morphium, Doc.of("drop", "v_life2"));
            run(morphium, Doc.of("insert", "v_life2", "documents", List.of(Doc.of("a", -1))));
            assertEquals(0, codeOf(run(morphium, "admin", Doc.of("renameCollection", morphium.getDatabase() + "." + c,
                    "to", morphium.getDatabase() + ".v_life2", "dropTarget", true))));
            assertEquals(121, codeOf(run(morphium, Doc.of("insert", "v_life2", "documents", List.of(Doc.of("a", -1))))));
            assertEquals(0, codeOf(run(morphium, invalid)));
            // and a plain collection renamed onto it removes it
            assertEquals(0, codeOf(run(morphium, "admin", Doc.of("renameCollection", morphium.getDatabase() + "." + c,
                    "to", morphium.getDatabase() + ".v_life2", "dropTarget", true))));
            assertEquals(0, codeOf(run(morphium, Doc.of("insert", "v_life2", "documents", List.of(Doc.of("a", -1))))));

            fresh(morphium, c, Doc.of("validator", RULE));
            run(morphium, Doc.of("dropDatabase", 1));
            assertEquals(0, codeOf(run(morphium, invalid)));
        }
    }
    /** collMod: codes and resulting options as mongod 9.0.4 */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void collModChangesTheRule(Morphium morphium) throws Exception {
        try (morphium) {
            String c = "v_mod";
            run(morphium, Doc.of("drop", c));
            Function<Map<String, Object>, Integer> mod = change -> {
                Map<String, Object> command = Doc.of("collMod", c);
                command.putAll(change);
                return codeOf(run(morphium, command));
            };
            Map<String, Object> invalid = Doc.of("insert", c, "documents", List.of(Doc.of("a", -1)));
            assertEquals(26, mod.apply(Doc.of("validator", RULE)));
            assertEquals(0, codeOf(run(morphium, Doc.of("insert", c, "documents", List.of(Doc.of("_id", 1, "a", -1))))));
            assertEquals(0, mod.apply(Doc.of()));
            assertEquals(40415, mod.apply(Doc.of("bogus", 1)));
            assertEquals(14, mod.apply(Doc.of("validator", 5)));
            assertEquals(2, mod.apply(Doc.of("validator", Doc.of("$foo", 1))));
            assertEquals(2, mod.apply(Doc.of("validationLevel", "bogus")));
            assertEquals(0, mod.apply(Doc.of("validationLevel", "moderate")));
            assertEquals(List.of("validationLevel", "validationAction"), new ArrayList<>(optionsOf(morphium, c).keySet()));
            assertEquals(0, mod.apply(Doc.of("validator", RULE)));
            assertEquals("moderate", optionsOf(morphium, c).get("validationLevel"));
            assertEquals(121, codeOf(run(morphium, invalid)));
            assertEquals(0, mod.apply(Doc.of("validator", Doc.of())));
            assertEquals(0, codeOf(run(morphium, invalid)));
            assertNull(optionsOf(morphium, c).get("validator"));

            // to constraint: from strict, prepared, and with valid data only
            assertEquals(0, mod.apply(Doc.of("validator", RULE, "validationLevel", "strict", "validationAction", "warn")));
            assertEquals(12370902, mod.apply(Doc.of("validationLevel", "constraint", "validationAction", "error")));
            run(morphium, Doc.of("delete", c, "deletes", List.of(Doc.of("q", Doc.of(), "limit", 0))));
            assertEquals(2, mod.apply(Doc.of("validationLevel", "constraint")), "with warn");
            assertEquals(2, mod.apply(Doc.of("validationLevel", "constraint", "validationAction", "error")), "not prepared");
            assertEquals(0, mod.apply(Doc.of("validationAction", "error")));
            assertEquals(0, mod.apply(Doc.of("prepareConstraintValidationLevel", true)));
            Map<String, Object> bypass = new LinkedHashMap<>(invalid);
            bypass.put("bypassDocumentValidation", true);
            assertEquals(2, codeOf(run(morphium, bypass)), "no bypass while prepared");
            assertEquals(0, mod.apply(Doc.of("validationLevel", "constraint")));
            assertNull(optionsOf(morphium, c).get("prepareConstraintValidationLevel"));
            assertEquals(2, mod.apply(Doc.of("validator", Doc.of("a", 1))));
            assertEquals(2, mod.apply(Doc.of("validationAction", "warn")));
            assertEquals(0, mod.apply(Doc.of("validationLevel", "strict")));
            assertEquals(0, mod.apply(Doc.of("validationAction", "warn")));
            assertEquals(0, codeOf(run(morphium, invalid)));
        }
    }

    /** create refuses an option it does not know instead of ignoring it, and takes the harmless ones */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void createRefusesUnknownOptions(Morphium morphium) throws Exception {
        try (morphium) {
            String c = "v_options";
            run(morphium, Doc.of("drop", c));
            assertEquals(40415, codeOf(run(morphium, Doc.of("create", c, "bogus", 1))));
            assertEquals(40415, codeOf(run(morphium, Doc.of("create", c, "prepareConstraintValidationLevel", true))));
            assertEquals(72, codeOf(run(morphium, Doc.of("create", c, "expireAfterSeconds", 10))));
            assertEquals(0, codeOf(run(morphium, Doc.of("create", c, "comment", "x", "writeConcern", Doc.of("w", 1), "maxTimeMS", 10000,
                                              "indexOptionDefaults", Doc.of(), "idIndex", Doc.of("key", Doc.of("_id", 1), "name", "_id_")))));
        }
    }

    /** T8: what Morphium itself sends for an entity with a schema and a collation is accepted, and the rule applies */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void entityWithSchemaAndCollation(Morphium morphium) throws Exception {
        try (morphium) {
            morphium.dropCollection(Checked.class);
            MorphiumWriterImpl.createCollectionWithEntityOptions(morphium, Checked.class, morphium.getMapper().getCollectionName(Checked.class));
            Checked good = new Checked();
            good.name = "x";
            morphium.store(good);
            assertEquals(1, morphium.createQueryFor(Checked.class).countAll());
            assertEquals(121, codeOf(run(morphium, Doc.of("insert", morphium.getMapper().getCollectionName(Checked.class),
                    "documents", List.of(Doc.of("other", 1))))));
        }
    }

    @Entity(schemaDef = "{ \"name\": { \"$exists\": true } }", validationLevel = Entity.ValidationLevel.strict,
            validationAction = Entity.ValidationAction.error)
    @Collation(locale = "de")
    public static class Checked {
        @Id
        public MorphiumId id;
        public String name;
    }

}
