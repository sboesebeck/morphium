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
            }
        }
        assertEquals(457, rows, "the measured table has 457 rows");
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
        assertEquals(20, code(parse("{\"aggregate\":\"src\",\"pipeline\":[{\"$lookup\":{\"from\":\"ok\",\"pipeline\":[{\"$facet\":{\"f\":[{\"$out\":{\"db\":\"x\",\"coll\":\"a$b\"}}]}}],\"as\":\"z\"}}],\"$db\":\"w22_ns\"}")));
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
}
