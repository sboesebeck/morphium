package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("core")
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class MapReduceSandboxTest extends MultiDriverTestBase {
    private static final String COLL = "mr_sandbox";

    private static int code(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException e && e.getMongoCode() instanceof Number n) {
                return n.intValue();
            }
        }
        return -1;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mapReduceValuesAreDataAndErrorsAbort(Morphium m) throws Exception {
        try (m) {
            String evil = "a\\\"; globalThis.z=1; //";
            String newline = "a\nb\\";
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                try {
                    new DropMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).execute();
                } catch (Exception ignored) {
                }
                new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setDocuments(List.of(
                        Doc.of("_id", 1, "k", evil, "x", evil),
                        Doc.of("_id", 2, "k", evil, "x", newline),
                        Doc.of("_id", 3, "k", "plain", "x", newline))).execute();

                List<Map<String, Object>> res = new MapReduceCommand(con).setDb(m.getDatabase()).setColl(COLL)
                        .setMap("function(){ emit(this.k, this.x); }")
                        .setReduce("function(k, vals){ return [k, vals, typeof globalThis.z]; }")
                        .setOutConfig(Doc.of("inline", 1)).execute();
                assertEquals(2, res.size());
                Map<String, Object> row = res.stream().filter(r -> evil.equals(r.get("_id"))).findFirst().orElse(null);
                if (row == null) {
                    throw new AssertionError("no result for injected key: " + res);
                }
                List<?> value = (List<?>) row.get("value");
                assertEquals(evil, value.get(0));
                assertEquals(java.util.Set.of(evil, newline), new java.util.HashSet<>((List<?>) value.get(1)));
                assertEquals("undefined", value.get(2), "data must not run as code: " + value);

                MorphiumDriverException err = assertThrows(MorphiumDriverException.class,
                        () -> new MapReduceCommand(con).setDb(m.getDatabase()).setColl(COLL)
                            .setMap("function(){ throw new Error('boom'); }")
                            .setReduce("function(k, vals){ return 1; }")
                            .setOutConfig(Doc.of("inline", 1)).execute());
                assertEquals(139, code(err), err.getMessage());
                assertTrue(err.getMessage().contains("boom"), err.getMessage());
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }


    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void emittedProtoFieldStaysData(Morphium m) throws Exception {
        try (m) {
            String coll = "mr_proto";
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                try {
                    new DropMongoCommand(con).setDb(m.getDatabase()).setColl(coll).execute();
                } catch (Exception ignored) {
                }
                new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(
                        Doc.of("_id", 1, "__proto__", Doc.of("p", 1), "k", 2))).execute();
                List<Map<String, Object>> res = new MapReduceCommand(con).setDb(m.getDatabase()).setColl(coll)
                        .setMap("function(){ emit(this.k, this); }")
                        .setReduce("function(k, vals){ return vals[0]; }")
                        .setOutConfig(Doc.of("inline", 1)).execute();
                assertEquals(1, res.size());
                Map<?, ?> value = (Map<?, ?>) res.get(0).get("value");
                assertNotNull(value.get("__proto__"), "emitted object must keep __proto__ as data: " + value);
                assertEquals(1, ((Number) ((Map<?, ?>) value.get("__proto__")).get("p")).intValue());
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mapReduceObjectIdKeyAndValueTypesParity(Morphium m) throws Exception {
        try (m) {
            String coll = "mr_oid_types";
            String hex = "507f1f77bcf86cd799439011";
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                try {
                    new DropMongoCommand(con).setDb(m.getDatabase()).setColl(coll).execute();
                } catch (Exception ignored) {
                }
                new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(
                        Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 2))).execute();
                List<Map<String, Object>> keyRows = new MapReduceCommand(con).setDb(m.getDatabase()).setColl(coll)
                        .setMap("function(){ emit(ObjectId('" + hex + "'), 1); }")
                        .setReduce("function(k, v){ return 1; }")
                        .setOutConfig(Doc.of("inline", 1)).execute();
                assertEquals(1, keyRows.size());
                Object mrKey = keyRows.get(0).get("_id");
                assertTrue(mrKey instanceof de.caluga.morphium.driver.MorphiumId, String.valueOf(mrKey));
                assertEquals(hex, mrKey.toString());
                assertEquals(1, ((Number) keyRows.get(0).get("value")).intValue());

                List<Map<String, Object>> valueRows = new MapReduceCommand(con).setDb(m.getDatabase()).setColl(coll)
                        .setMap("function(){ emit(this._id, ObjectId('" + hex + "')); }")
                        .setReduce("function(k, v){ return v[0]; }")
                        .setOutConfig(Doc.of("inline", 1)).execute();
                assertEquals(2, valueRows.size());
                for (Map<String, Object> row : valueRows) {
                    assertTrue(row.get("value") instanceof de.caluga.morphium.driver.MorphiumId, String.valueOf(row));
                    assertEquals(hex, row.get("value").toString());
                }
                // a function text ending in a semicolon or a block comment is accepted, one ending in a
                // line comment is a compile error (measured on mongod 9.0.4)
                for (String tail : List.of(";", " ; ", " /* c */")) {
                    List<Map<String, Object>> rows = new MapReduceCommand(con).setDb(m.getDatabase()).setColl(coll)
                            .setMap("function(){ emit(1, 1); }" + tail)
                            .setReduce("function(k, v){ return v.length; }" + tail)
                            .setOutConfig(Doc.of("inline", 1)).execute();
                    assertEquals(1, rows.size(), tail);
                }
                assertThrows(Exception.class, () -> new MapReduceCommand(con).setDb(m.getDatabase()).setColl(coll)
                        .setMap("function(){ emit(1, 1); } // c")
                        .setReduce("function(k, v){ return v.length; }")
                        .setOutConfig(Doc.of("inline", 1)).execute());
                // JSON.stringify of an ObjectId is {"$oid": hex} on mongod; an empty object here once merged
                // all ids into one group
                List<Map<String, Object>> jsonRows = new MapReduceCommand(con).setDb(m.getDatabase()).setColl(coll)
                        .setMap("function(){ emit(JSON.stringify(ObjectId('507f1f77bcf86cd79943901' + this._id)), 1); }")
                        .setReduce("function(k, v){ return v.length; }")
                        .setOutConfig(Doc.of("inline", 1)).execute();
                java.util.Set<Object> jsonKeys = new java.util.HashSet<>();
                for (Map<String, Object> row : jsonRows) {
                    jsonKeys.add(row.get("_id"));
                }
                assertEquals(java.util.Set.of("{\"$oid\":\"507f1f77bcf86cd799439011\"}",
                        "{\"$oid\":\"507f1f77bcf86cd799439012\"}"), jsonKeys);
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }
}
