package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("inmemory")
public class WhereScopeTest {

    @Test
    public void findWithWhereCreatesOneContextForAThousandDocuments() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.setExpireCheck(3_600_000);
        drv.connect();
        try {
            List<Map<String, Object>> docs = new ArrayList<>();
            for (int i = 0; i < 1000; i++) {
                docs.add(Doc.of("_id", i, "a", i));
            }
            new InsertMongoCommand(drv).setDb("where_scope_db").setColl("where_many").setDocuments(docs).execute();
            JsSandbox.resetContextCount();
            List<Map<String, Object>> res = new FindCommand(drv).setDb("where_scope_db").setColl("where_many")
                    .setFilter(Doc.of("$where", "this.a >= 0")).execute();
            assertEquals(1000, res.size());
            assertEquals(1, JsSandbox.contextCount(), "one context per find scope");
        } finally {
            drv.close();
        }
    }

    @Test
    public void mapReduceUsesOneContextPerCommand() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.setExpireCheck(3_600_000);
        drv.connect();
        try {
            new InsertMongoCommand(drv).setDb("mr_scope_db").setColl("mr_c").setDocuments(List.of(
                    Doc.of("_id", 1, "v", "a"), Doc.of("_id", 2, "v", "a"))).execute();
            JsSandbox.resetContextCount();
            var res = drv.mapReduce("mr_scope_db", "mr_c", "function(){ emit(this.v, 1); }",
                    "function(k, vals){ return vals.length; }");
            assertEquals(1, res.size());
            assertEquals(1, JsSandbox.contextCount(), "one context per mapReduce command");
        } finally {
            drv.close();
        }
    }
}
