package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.MongoJSScript;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * GitHub #603: a document with JavaScript code with scope reaches the server and is read back, with the fields after it.
 */
@Tag("core")
public class JavaScriptWithScopeStoreTest extends MultiDriverTestBase {

    private static final String COLLECTION = "javascript_with_scope";
    private static final String SCRIPT = "return '\u00fc\u20ac\ud83d\ude00' + x;";

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void codeWithScopeIsInsertedAndReadBack(Morphium m) throws Exception {
        try (m) {
            InsertMongoCommand insert = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLLECTION);

            try {
                insert.setDocuments(List.of(Doc.of("_id", "js", "f", new MongoJSScript(SCRIPT, Doc.of("x", 1)), "after", "still here")));
                Map<String, Object> answer = insert.execute();
                assertEquals(1, ((Number) answer.get("n")).intValue(), String.valueOf(answer));
            } finally {
                insert.releaseConnection();
            }

            FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLLECTION)
                // the server is asked for the stored type; the $type matcher of the InMemoryDriver, which PoppyDB uses too, does not know 15 (#604)
                .setFilter(m.getDriver() instanceof InMemoryDriver || m.getDriver().isPoppyDB() ? Doc.of("_id", "js") : Doc.of("f", Doc.of("$type", 15)));

            try {
                List<Map<String, Object>> found = find.execute();
                assertEquals(1, found.size());
                assertEquals("still here", found.get(0).get("after"));
                MongoJSScript f = (MongoJSScript) found.get(0).get("f");
                assertEquals(SCRIPT, f.getJs());
                assertEquals(Doc.of("x", 1), f.getContext());
            } finally {
                find.releaseConnection();
            }
        }
    }
}
