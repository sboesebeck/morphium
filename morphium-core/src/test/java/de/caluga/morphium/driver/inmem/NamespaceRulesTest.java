package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.json.simple.parser.ContainerFactory;
import org.json.simple.parser.JSONParser;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;

/** #551 part B: measured mongod namespace table and the v2 corrections around it. */
@Tag("inmemory")
public class NamespaceRulesTest {

    @SuppressWarnings("unchecked")
    private static final ContainerFactory ORDERED = new ContainerFactory() {
        @Override
        public Map createObjectContainer() {
            return new LinkedHashMap();
        }

        @Override
        public List creatArrayContainer() {
            return new ArrayList();
        }
    };

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parse(String json) throws Exception {
        return (Map<String, Object>) new JSONParser().parse(json, ORDERED);
    }

    private static int code(Map<String, Object> command) {
        NamespaceRules.Refusal refusal = NamespaceRules.checkCommand(command);
        return refusal == null ? 0 : refusal.code();
    }

    @Test
    public void matchesAllMeasuredMongodRows() throws Exception {
        int rows = 0;
        List<String> mismatches = new ArrayList<>();
        NamespaceRules.Lookup nothingExists = new NamespaceRules.Lookup() {
            @Override
            public boolean databaseExists(String db) {
                return false;
            }

            @Override
            public boolean collectionExists(String db, String coll) {
                return false;
            }
        };
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                NamespaceRulesTest.class.getResourceAsStream("/namespace-rules-measured.tsv"),
                StandardCharsets.UTF_8))) {
            String line = reader.readLine();
            assertEquals("command\texpected", line);
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                rows++;
                int tab = line.indexOf('\t');
                String json = line.substring(0, tab);
                String expected = line.substring(tab + 1);
                Map<String, Object> command = parse(json);
                NamespaceRules.Refusal refusal = NamespaceRules.checkCommand(command);
                int actual = refusal == null ? 0 : refusal.code();
                int expectedCode = "pass".equals(expected) ? 0 : Integer.parseInt(expected);
                if (actual != expectedCode) {
                    mismatches.add(json + " expected=" + expected + " actual=" + actual
                            + (refusal == null ? "" : " msg=" + refusal.message()));
                }
                Map<String, Object> commandCopy = parse(json);
                NamespaceRules.Refusal withLookup = NamespaceRules.checkCommand(commandCopy, nothingExists);
                int actualWithLookup = withLookup == null ? 0 : withLookup.code();
                if (actualWithLookup != expectedCode) {
                    mismatches.add(json + " [empty lookup] expected=" + expected + " actual="
                            + actualWithLookup
                            + (withLookup == null ? "" : " msg=" + withLookup.message()));
                }
            }
        }
        assertEquals(500, rows, "the measured table has 500 rows");
        assertTrue(mismatches.isEmpty(), () -> mismatches.size() + " mismatches:\n"
                + String.join("\n", mismatches.subList(0, Math.min(20, mismatches.size()))));
    }

    @Test
    public void messageAndCodeNameShapes() throws Exception {
        NamespaceRules.Refusal refusal = NamespaceRules.checkCommand(
                parse("{\"insert\":\"system.foo\",\"documents\":[],\"$db\":\"w22_ns\"}"));
        assertNotNull(refusal);
        assertEquals(73, refusal.code());
        assertEquals("InvalidNamespace", refusal.codeName());
        assertTrue(refusal.message().contains("Invalid system namespace: w22_ns.system.foo"));

        refusal = NamespaceRules.checkCommand(
                parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$merge\":{\"into\":\"\"}}],\"cursor\":{},\"$db\":\"w22_ns\"}"));
        assertNotNull(refusal);
        assertEquals(5786800, refusal.code());
        assertEquals("Location5786800", refusal.codeName());
    }

    @Test
    public void missingOrNonStringDatabase() throws Exception {
        assertEquals(40414, code(parse("{\"ping\":1}")));
        assertEquals(14, code(parse("{\"ping\":1,\"$db\":5}")));
        assertNull(NamespaceRules.checkCommand(parse("{\"hello\":\"\",\"$db\":\"admin\"}")));
        assertEquals(0, code(parse("{\"totallyUnknown\":1,\"$db\":\"a/b\"}")));
    }

    @Test
    public void collectionFirstValueTypesAndAggregateNumbers() throws Exception {
        assertEquals(73, code(parse("{\"find\":5,\"$db\":\"w22_ns\"}")));
        assertEquals(73, code(parse("{\"insert\":{\"a\":1},\"$db\":\"w22_ns\"}")));
        assertEquals(0, code(parse("{\"aggregate\":1,\"pipeline\":[],\"cursor\":{},\"$db\":\"w22_ns\"}")));
        assertEquals(2, code(parse("{\"aggregate\":2,\"pipeline\":[],\"cursor\":{},\"$db\":\"w22_ns\"}")));
        assertEquals(73, code(parse("{\"aggregate\":{\"x\":1},\"pipeline\":[],\"$db\":\"w22_ns\"}")));
    }

    @Test
    public void systemCollectionsDependOnDatabase() throws Exception {
        assertEquals(0, code(parse("{\"insert\":\"system.roles\",\"documents\":[],\"$db\":\"admin\"}")));
        assertEquals(0, code(parse("{\"insert\":\"system.version\",\"documents\":[],\"$db\":\"admin\"}")));
        assertEquals(73, code(parse("{\"insert\":\"system.roles\",\"documents\":[],\"$db\":\"w22_ns\"}")));
        assertEquals(0, code(parse("{\"insert\":\"system.sessions\",\"documents\":[],\"$db\":\"config\"}")));
        assertEquals(0, code(parse("{\"insert\":\"system.preimages\",\"documents\":[],\"$db\":\"config\"}")));
        assertEquals(73, code(parse("{\"insert\":\"system.sessions\",\"documents\":[],\"$db\":\"admin\"}")));
        assertEquals(0, code(parse("{\"insert\":\"system.replset\",\"documents\":[],\"$db\":\"local\"}")));
        assertEquals(0, code(parse("{\"insert\":\"system.js\",\"documents\":[],\"$db\":\"w22_ns\"}")));
        assertEquals(0, code(parse("{\"insert\":\"system.resharding.x\",\"documents\":[],\"$db\":\"w22_ns\"}")));
        assertEquals(73, code(parse("{\"insert\":\"system.buckets.x\",\"documents\":[],\"$db\":\"admin\"}")));
        assertEquals(73, code(parse("{\"delete\":\"system.profile\",\"deletes\":[],\"$db\":\"admin\"}")));
        assertEquals(0, code(parse("{\"create\":\"system.profile\",\"$db\":\"admin\"}")));
        assertEquals(20, code(parse("{\"drop\":\"system.users\",\"$db\":\"admin\"}")));
    }

    @Test
    public void targetStagesAndNestedPipelines() throws Exception {
        assertEquals(73, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$out\":{\"db\":\"a$b\",\"coll\":\"c\"}}],\"$db\":\"w22_ns\"}")));
        assertEquals(20, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$out\":\"a$b\"}],\"$db\":\"w22_ns\"}")));
        assertEquals(31319, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$merge\":{\"into\":\"system.foo\"}}],\"$db\":\"w22_ns\"}")));
        assertEquals(73, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$merge\":{\"into\":{\"db\":\"a$b\",\"coll\":\"c\"}}}],\"$db\":\"w22_ns\"}")));
        assertEquals(20, code(parse("{\"mapReduce\":\"src\",\"out\":\"a$b\",\"$db\":\"w22_ns\"}")));
        assertEquals(17385, code(parse("{\"mapReduce\":\"src\",\"out\":\"system.foo\",\"$db\":\"w22_ns\"}")));
        assertEquals(31319, code(parse("{\"mapReduce\":\"src\",\"out\":{\"reduce\":\"system.foo\"},\"$db\":\"w22_ns\"}")));
        assertEquals(31319, code(parse("{\"mapReduce\":\"src\",\"out\":{\"merge\":\"system.foo\"},\"$db\":\"w22_ns\"}")));
        assertEquals(73, code(parse("{\"mapReduce\":\"src\",\"out\":\"c\",\"$db\":\"a$b\"}")));
        assertEquals(40600, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$lookup\":{\"from\":\"ok\",\"pipeline\":[{\"$facet\":{\"f\":[{\"$out\":{\"db\":\"x\",\"coll\":\"a$b\"}}]}}],\"as\":\"z\"}}],\"$db\":\"w22_ns\"}")));
        assertEquals(0, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$lookup\":{\"from\":\"a$b\",\"pipeline\":[],\"as\":\"z\"}},{\"$graphLookup\":{\"from\":\"$x\",\"as\":\"g\"}},{\"$unionWith\":\"$u\"}],\"$db\":\"w22_ns\"}")));
        assertEquals(73, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$graphLookup\":{\"from\":\"\",\"as\":\"g\"}}],\"$db\":\"w22_ns\"}")));
        assertEquals(73, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$unionWith\":{\"coll\":\"\",\"pipeline\":[]}}],\"$db\":\"w22_ns\"}")));
    }

    @Test
    public void explainGetMoreBulkWriteAndLengthBoundary() throws Exception {
        assertEquals(73, code(parse("{\"explain\":{\"find\":\"a$b\"},\"$db\":\"w22_ns\"}")));
        assertEquals(0, code(parse("{\"explain\":{\"insert\":\"c\"},\"$db\":\"a$b\"}")));
        assertEquals(73, code(parse("{\"explain\":{\"aggregate\":\"src\",\"pipeline\":[{\"$out\":{\"db\":\"../x\",\"coll\":\"c\"}}]},\"$db\":\"w22_ns\"}")));
        assertEquals(0, code(parse("{\"explain\":{\"aggregate\":\"src\",\"pipeline\":[{\"$out\":\"a$b\"}]},\"$db\":\"w22_ns\"}")));
        assertEquals(0, code(parse("{\"getMore\":123,\"collection\":\"$cmd.aggregate\",\"$db\":\"a$b\"}")));
        assertEquals(73, code(parse("{\"getMore\":123,\"collection\":\".x\",\"$db\":\"w22_ns\"}")));
        String coll255 = "n".repeat(255 - "w22_ns.".length());
        String coll256 = coll255 + "x";
        String ok255 = "{\"insert\":\"" + coll255 + "\",\"documents\":[],\"$db\":\"w22_ns\"}";
        String bad256 = "{\"insert\":\"" + coll256 + "\",\"documents\":[],\"$db\":\"w22_ns\"}";
        assertEquals(0, code(parse(ok255)));
        assertEquals(73, code(parse(bad256)));
        assertEquals(73, code(parse("{\"bulkWrite\":1,\"ops\":[],\"nsInfo\":[{\"ns\":\"w22_ns.a$b\"}],\"$db\":\"admin\"}")));
    }

    @Test
    public void existingNamespaceLookup() throws Exception {
        NamespaceRules.Lookup existing = new NamespaceRules.Lookup() {
            @Override
            public boolean databaseExists(String db) {
                return "a b".equals(db);
            }

            @Override
            public boolean collectionExists(String db, String coll) {
                return "a b".equals(db) && ".a".equals(coll);
            }
        };
        assertNull(NamespaceRules.checkCommand(
                parse("{\"find\":\".a\",\"$db\":\"a b\"}"), existing));
        assertNull(NamespaceRules.checkCommand(
                parse("{\"find\":\"missing\",\"$db\":\"a b\"}"), existing));
        assertEquals(73, NamespaceRules.checkCommand(
                parse("{\"find\":\".missing\",\"$db\":\"a b\"}"), existing).code());
        assertEquals(73, NamespaceRules.checkCommand(
                parse("{\"insert\":\".a\",\"documents\":[],\"$db\":\"a b\"}"), existing).code());
        assertNull(NamespaceRules.checkCommand(
                parse("{\"renameCollection\":\"a b..a\",\"to\":\"w22_ns.t\",\"$db\":\"admin\"}"), existing));
        assertEquals(73, NamespaceRules.checkCommand(
                parse("{\"renameCollection\":\"w22_ns.t\",\"to\":\"a b..a\",\"$db\":\"admin\"}"), existing).code());
    }

    private static NamespaceRules.Lookup existingInvalidNames() {
        return new NamespaceRules.Lookup() {
            @Override
            public boolean databaseExists(String db) {
                return "a b".equals(db) || "admin".equals(db) || "w22_ns".equals(db);
            }

            @Override
            public boolean collectionExists(String db, String coll) {
                return ("a b".equals(db) && ".a".equals(coll))
                        || ("admin".equals(db) && "system.users".equals(coll))
                        || ("w22_ns".equals(db) && "src".equals(coll));
            }
        };
    }

    private static int code(Map<String, Object> command, NamespaceRules.Lookup lookup) {
        NamespaceRules.Refusal refusal = NamespaceRules.checkCommand(command, lookup);
        return refusal == null ? 0 : refusal.code();
    }

    @Test
    public void c4ExcusesOnlyNameViolationsOfExistingReads() throws Exception {
        NamespaceRules.Lookup lookup = existingInvalidNames();
        String db = "a b";
        for (String json : List.of(
                "{\"find\":\".a\",\"$db\":\"a b\"}",
                "{\"count\":\".a\",\"$db\":\"a b\"}",
                "{\"distinct\":\".a\",\"key\":\"x\",\"$db\":\"a b\"}",
                "{\"aggregate\":\".a\",\"pipeline\":[{\"$lookup\":{\"from\":\".a\",\"as\":\"z\"}}],\"$db\":\"a b\"}",
                "{\"listCollections\":1,\"$db\":\"a b\"}",
                "{\"listIndexes\":\".a\",\"$db\":\"a b\"}",
                "{\"getMore\":1,\"collection\":\".a\",\"$db\":\"a b\"}",
                "{\"killCursors\":\".a\",\"cursors\":[],\"$db\":\"a b\"}",
                "{\"dbHash\":1,\"$db\":\"a b\"}",
                "{\"validate\":\".a\",\"$db\":\"a b\"}",
                "{\"collStats\":\".a\",\"$db\":\"a b\"}",
                "{\"dbStats\":1,\"$db\":\"a b\"}",
                "{\"explain\":{\"find\":\".a\"},\"$db\":\"a b\"}",
                "{\"explain\":{\"aggregate\":\".a\",\"pipeline\":[]},\"$db\":\"a b\"}",
                "{\"drop\":\".a\",\"$db\":\"a b\"}",
                "{\"dropDatabase\":1,\"$db\":\"a b\"}",
                "{\"dropIndexes\":\".a\",\"index\":\"x_1\",\"$db\":\"a b\"}",
                "{\"renameCollection\":\"a b..a\",\"to\":\"w22_ns.t\",\"$db\":\"admin\"}")) {
            assertEquals(0, code(parse(json), lookup), json);
        }

        for (String json : List.of(
                "{\"insert\":\".a\",\"documents\":[],\"$db\":\"a b\"}",
                "{\"update\":\".a\",\"updates\":[],\"$db\":\"a b\"}",
                "{\"delete\":\".a\",\"deletes\":[],\"$db\":\"a b\"}",
                "{\"findAndModify\":\".a\",\"query\":{},\"update\":{},\"$db\":\"a b\"}",
                "{\"create\":\".a\",\"$db\":\"a b\"}",
                "{\"createIndexes\":\".a\",\"indexes\":[],\"$db\":\"a b\"}",
                "{\"aggregate\":\".a\",\"pipeline\":[{\"$out\":\"w22_ns.t\"}],\"$db\":\"a b\"}",
                "{\"aggregate\":\".a\",\"pipeline\":[{\"$merge\":\"w22_ns.t\"}],\"$db\":\"a b\"}",
                "{\"mapReduce\":\".a\",\"out\":{\"inline\":1},\"$db\":\"a b\"}",
                "{\"find\":5,\"$db\":\"a b\"}",
                "{\"drop\":5,\"$db\":\"a b\"}",
                "{\"aggregate\":{\"x\":1},\"pipeline\":[],\"$db\":\"a b\"}",
                "{\"getMore\":1,\"collection\":5,\"$db\":\"a b\"}",
                "{\"aggregate\":\"src\",\"pipeline\":[{\"$unionWith\":{\"coll\":5}}],\"$db\":\"w22_ns\"}",
                "{\"aggregate\":\"src\",\"pipeline\":[{\"$lookup\":{\"from\":5,\"as\":\"z\"}}],\"$db\":\"w22_ns\"}",
                "{\"aggregate\":\"src\",\"pipeline\":[{\"$merge\":{\"into\":5}}],\"$db\":\"w22_ns\"}",
                "{\"aggregate\":\"src\",\"pipeline\":[{\"$out\":5}],\"$db\":\"w22_ns\"}",
                "{\"renameCollection\":\"w22_ns.src\",\"to\":\"a b..a\",\"$db\":\"admin\"}",
                "{\"renameCollection\":\"admin.system.users\",\"to\":\"admin.tgt\",\"$db\":\"admin\"}")) {
            assertTrue(code(parse(json), lookup) != 0, json);
        }
        assertEquals(73, code(parse("{\"find\":5,\"$db\":\"w22_ns\"}"), lookup));
        assertEquals(73, code(parse("{\"drop\":5,\"$db\":\"w22_ns\"}"), lookup));
        assertEquals(73, code(parse("{\"aggregate\":{\"x\":1},\"pipeline\":[],\"$db\":\"w22_ns\"}"), lookup));
        assertEquals(14, code(parse("{\"getMore\":1,\"collection\":5,\"$db\":\"w22_ns\"}"), lookup));
        assertEquals(14, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$unionWith\":{\"coll\":5}}],\"$db\":\"w22_ns\"}"), lookup));
        assertEquals(9, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$lookup\":{\"from\":5,\"as\":\"z\"}}],\"$db\":\"w22_ns\"}"), lookup));
        assertEquals(16990, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$out\":5}],\"$db\":\"w22_ns\"}"), lookup));
        assertEquals(20, code(parse("{\"renameCollection\":\"admin.system.users\",\"to\":\"admin.tgt\",\"$db\":\"admin\"}"), lookup));
        assertEquals(20, code(parse("{\"renameCollection\":\"admin.system.users\",\"to\":\"w22_ns.tgt\",\"$db\":\"admin\"}"), lookup));
        assertEquals(20, code(parse("{\"renameCollection\":\"admin.system.users\",\"to\":\"w22_ns.tgt\",\"$db\":\"admin\"}")));

        assertNull(NamespaceRules.checkCommand(
                parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$merge\":\"tgt\"}],\"$db\":\"w22_ns\"}"),
                lookup));
        assertNull(NamespaceRules.checkCommand(
                parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$merge\":\"tgt\"}],\"$db\":\"w22_ns\"}")));
        assertEquals(20, code(parse("{\"mapReduce\":\"src\",\"out\":{\"replace\":\"a$b\"},\"$db\":\"w22_ns\"}")));
        assertEquals(73, code(parse("{\"mapReduce\":\"src\",\"out\":{\"db\":\"a/b\",\"replace\":\"c\"},\"$db\":\"w22_ns\"}")));
    }

    @Test
    public void existingSourceUnderAnyInvalidNameCanBeRenamedAway() {
        NamespaceRules.Lookup everythingExists = new NamespaceRules.Lookup() {
            @Override
            public boolean databaseExists(String db) {
                return true;
            }

            @Override
            public boolean collectionExists(String db, String coll) {
                return true;
            }
        };
        String tooLong = "x".repeat(250);
        for (String source : List.of("w22_ns.a$b", "w22_ns." + tooLong, "a$d.c", "a b.a$b", "w22_ns..a", "a b.c")) {
            Map<String, Object> cmd = Doc.of("renameCollection", source, "to", "w22_ns.t", "$db", "admin");
            assertEquals(0, code(cmd, everythingExists), source);
            assertTrue(code(cmd) != 0, source + " without existing data");
        }
        for (String source : List.of("admin.system.users", "w22_ns.system.js", "w22_ns.system.foo")) {
            assertEquals(20, code(Doc.of("renameCollection", source, "to", "w22_ns.t", "$db", "admin"),
                    everythingExists), source);
        }
        // The target is never excused, and a level-1 violation on either side wins over the level-2 ones.
        for (String target : List.of("a b.c", "a b.a$b", "a b.system.foo")) {
            for (String source : List.of("w22_ns.src", "w22_ns.a$b")) {
                Map<String, Object> cmd = Doc.of("renameCollection", source, "to", target, "$db", "admin");
                assertEquals(73, code(cmd), source + " to " + target);
                assertEquals(73, code(cmd, everythingExists), source + " to " + target);
            }
        }
        assertEquals(73, code(Doc.of("renameCollection", "a b.a$b", "to", "w22_ns.t", "$db", "admin")));
        assertEquals(73, code(Doc.of("renameCollection", "w22_ns..a$b", "to", "w22_ns.t", "$db", "admin")));
        assertEquals(20, code(Doc.of("renameCollection", "w22_ns.a$b", "to", "w22_ns.c$d", "$db", "admin"),
                everythingExists));
        assertEquals(73, code(Doc.of("renameCollection", "w22_ns.src", "to", "w22_ns.t", "$db", "a b"),
                everythingExists));
    }

    @Test
    public void excusedStageDoesNotEndTheCheckOfThePipeline() {
        NamespaceRules.Lookup lookup = existingInvalidNames();
        List<Object> stages = List.of(".a", Doc.of("coll", ".a"));
        for (Object union : stages) {
            Map<String, Object> cmd = Doc.of("aggregate", ".a", "pipeline",
                    List.of(Doc.of("$unionWith", union), Doc.of("$lookup", Doc.of("from", "", "as", "z"))),
                    "$db", "a b");
            assertEquals(73, code(cmd, lookup), String.valueOf(union));
        }
        assertEquals(73, code(Doc.of("aggregate", ".a", "pipeline", List.of(Doc.of("$unionWith",
                Doc.of("coll", ".a", "pipeline", List.of(Doc.of("$lookup", Doc.of("from", "", "as", "z")))))),
                "$db", "a b"), lookup));
    }

    @Test
    public void explainExcusesTheSameLookupSourceAsTheCommand() {
        Map<String, Object> inner = Doc.of("aggregate", ".a", "pipeline",
                List.of(Doc.of("$lookup", Doc.of("from", ".a", "as", "z"))));
        assertEquals(0, code(Doc.of("explain", inner, "$db", "a b"), existingInvalidNames()));
        assertEquals(73, code(Doc.of("explain", inner, "$db", "w22_ns")));
    }

    @Test
    public void lookupFromOfAWrongTypeIsAParseError() {
        for (Object from : new Object[] {null, 5, Doc.of("db", "x", "coll", "y")}) {
            Map<String, Object> spec = Doc.of("as", "z");
            spec.put("from", from);
            Map<String, Object> cmd = Doc.of("aggregate", "src", "pipeline", List.of(Doc.of("$lookup", spec)),
                    "$db", "w22_ns");
            NamespaceRules.Refusal refusal = NamespaceRules.checkCommand(cmd);
            assertNotNull(refusal, String.valueOf(from));
            assertEquals(9, refusal.code());
            assertTrue(refusal.message().startsWith("$lookup 'from' field must be a string or an object"),
                    refusal.message());
        }
    }

    @Test
    public void deepNestingDoesNotOverflowAndExplainOfExplainIsRefused() throws Exception {
        List<Map<String, Object>> pipeline = List.of(Doc.of("$limit", 1));
        for (int i = 0; i < 200_000; i++) {
            pipeline = List.of(Doc.of("$facet", Map.of("f", pipeline)));
        }
        Map<String, Object> command = new LinkedHashMap<>();
        command.put("aggregate", "src");
        command.put("pipeline", pipeline);
        command.put("cursor", Doc.of());
        command.put("$db", "w22_ns");
        NamespaceRules.Refusal full = NamespaceRules.checkCommand(command);
        NamespaceRules.Refusal level1 = NamespaceRules.checkCommandLevel1(command);
        assertTrue(full == null || full.code() == 15, "full: " + full);
        assertTrue(level1 == null || level1.code() == 15, "level1: " + level1);

        Map<String, Object> explain = new LinkedHashMap<>();
        explain.put("explain", Map.of("explain", Map.of("find", "src")));
        explain.put("$db", "w22_ns");
        assertEquals(20, NamespaceRules.checkCommand(explain).code());
        assertEquals(20, NamespaceRules.checkCommandLevel1(explain).code());
    }

    @Test
    public void restoredNamespaceRulesAllowNormalSystemCollections() {
        assertNull(NamespaceRules.checkRestoredDatabase("admin"));
        assertEquals(73, NamespaceRules.checkRestoredDatabase("a b").code());
        assertEquals(73, NamespaceRules.checkRestoredDatabase("a$b").code());
        assertNull(NamespaceRules.checkRestoredCollection("admin", "system.users"));
        assertNull(NamespaceRules.checkRestoredCollection("admin", "system.roles"));
        assertNull(NamespaceRules.checkRestoredCollection("admin", "system.version"));
        assertNull(NamespaceRules.checkRestoredCollection("config", "system.sessions"));
        assertNull(NamespaceRules.checkRestoredCollection("local", "system.replset"));
        assertNull(NamespaceRules.checkRestoredCollection("w22_ns", "system.js"));
        assertNull(NamespaceRules.checkRestoredCollection("w22_ns", "system.resharding.x"));
        assertNull(NamespaceRules.checkRestoredCollection("w22_ns", "system.views"));
        assertNull(NamespaceRules.checkRestoredCollection("w22_ns", "system.profile"));
        assertEquals(73, NamespaceRules.checkRestoredCollection("w22_ns", "system.foo").code());
        assertEquals(73, NamespaceRules.checkRestoredCollection("w22_ns", "a$b").code());
        assertEquals(73, NamespaceRules.checkRestoredCollection("w22_ns", ".a").code());
        assertEquals(73, NamespaceRules.checkRestoredCollection("w22_ns",
                "x".repeat(256 - "w22_ns.".length())).code());
    }
}
