package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("inmemory")
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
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

    private static int code(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException e && e.getMongoCode() instanceof Number n) {
                return n.intValue();
            }
        }
        return -1;
    }

    @Test
    public void offSwitchReturnsMongodCodesAndTimeoutRecovers() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.setExpireCheck(3_600_000);
        drv.connect();
        try {
            new InsertMongoCommand(drv).setDb("js_opts_db").setColl("js_opts").setDocuments(List.of(
                    Doc.of("_id", 1, "a", 1))).execute();
            drv.setServerSideJavascriptEnabled(false);
            MorphiumDriverException where = assertThrows(MorphiumDriverException.class,
                    () -> new FindCommand(drv).setDb("js_opts_db").setColl("js_opts")
                        .setFilter(Doc.of("$where", "true")).execute());
            assertEquals(6108304, code(where));
            MorphiumDriverException mr = assertThrows(MorphiumDriverException.class,
                    () -> drv.mapReduce("js_opts_db", "js_opts", "function(){emit(1,1);}", "function(k,v){return 1;}"));
            assertEquals(31264, code(mr));
            // Expr.function evaluated outside any driver uses the documented defaults, not another driver's switch
            assertEquals(1, de.caluga.morphium.aggregation.Expr.function("function(){return 1;}", List.of()).evaluate(Doc.of()));

            drv.setServerSideJavascriptEnabled(true);
            drv.setJavascriptTimeoutMs(300);
            long start = System.nanoTime();
            MorphiumDriverException timeout = assertThrows(MorphiumDriverException.class,
                    () -> new FindCommand(drv).setDb("js_opts_db").setColl("js_opts")
                        .setFilter(Doc.of("$where", "while(true){}")).execute());
            long ms = (System.nanoTime() - start) / 1_000_000;
            assertEquals(11601, code(timeout));
            assertTrue(ms < 3000, "took " + ms + " ms");
            assertEquals(1, new FindCommand(drv).setDb("js_opts_db").setColl("js_opts")
                    .setFilter(Doc.of("$where", "this.a == 1")).execute().size());
        } finally {
            JsSandbox.resetForTest();
            drv.close();
        }
    }
}
