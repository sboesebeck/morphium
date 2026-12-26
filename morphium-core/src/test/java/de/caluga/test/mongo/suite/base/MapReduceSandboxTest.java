package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("core")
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
}
