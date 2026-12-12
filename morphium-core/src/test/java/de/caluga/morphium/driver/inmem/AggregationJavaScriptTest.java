package de.caluga.morphium.driver.inmem;

import com.mongodb.MongoException;
import com.mongodb.client.MongoClients;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@Tag("inmemory")
class AggregationJavaScriptTest {
    private static final String TEXT = "quotes \"' and \\ backslash\nnewline";
    private static final List<Map<String, Object>> INPUT = List.of(
        Doc.of("_id", 1, "key", "a", "v", 2, "text", TEXT),
        Doc.of("_id", 2, "key", "b", "v", null, "text", "two"),
        Doc.of("_id", 3, "key", "a", "v", 4, "text", "three"));

    private static Doc project(Object args, String body) {
        return Doc.of("$project", Doc.of("out", Doc.of("$function", Doc.of("lang", "js", "args", args, "body", body))));
    }

    private static Doc projection() {
        return project(Arrays.asList("$text", Doc.of("x", "$v"), List.of("$key"), null, "$missing"),
            "function(t,d,a,n,m){return {text:t, key:a[0], v:d.x, bothNull:n===null && m===null}}");
    }

    private static Doc accumulator() {
        return Doc.of("init", "function(k,x){return {key:k, total:x}}", "initArgs", List.of("$key", 10),
            "accumulate", "function(s,x){s.total += x || 0; return s}", "accumulateArgs", List.of("$v"),
            "merge", "function(){throw Error('unexpected merge')}", "lang", "js")
            .add("finalize", "function(s){return [s.key, s.total + 1]}");
    }

    private static Doc bucket() {
        var expr = Expr.accumulator("function(){return 1}", "function(s){return s===null ? 2 : null}",
            Expr.arrayExpr(), "function(a,b){return a+b}");
        return Doc.of("$bucket", Doc.of("groupBy", "$_id", "boundaries", List.of(1, 3, 4),
            "output", Doc.of("state", expr.toQueryObject())));
    }

    private static Doc group(Doc spec) {
        return Doc.of("$group", Doc.of("_id", Doc.of("key", "$key"), "out", Doc.of("$accumulator", spec),
            "count", Expr.accumulator("function(){return 0}", "function(s){return s+1}",
                Expr.arrayExpr(), "function(a,b){return a+b}").toQueryObject()));
    }

    private static List<Map<String, Object>> run(Doc stage) {
        return new InMemAggregator<>(null, Map.class, Map.class).execStep(stage, INPUT);
    }

    @Test
    void scopedExecutionIsIsolatedAndBounded() {
        Expr function = Expr.function("function(){return typeof globalThis.previous === 'undefined' && (globalThis.previous=true)}");
        assertThrows(UnsupportedOperationException.class, () -> function.evaluate(Doc.of()));
        assertThrows(UnsupportedOperationException.class, () -> run(group(accumulator())));
        AggregationJavaScript.withEnabled(() -> {
            assertEquals(true, function.evaluate(Doc.of()));
            assertEquals(true, function.evaluate(Doc.of()));
            assertThrows(MorphiumDriverException.class,
                () -> Expr.function("function(){return Java.type('java.lang.String').valueOf(1)}").evaluate(Doc.of()));
            assertThrows(MorphiumDriverException.class,
                () -> Expr.function("function(){let i=0; while(true){i++}}").evaluate(Doc.of()));
            assertThrows(MorphiumDriverException.class,
                () -> Expr.function("function(){return new Array(100001).fill(0)}").evaluate(Doc.of()));
            return null;
        });
        assertThrows(UnsupportedOperationException.class, () -> function.evaluate(Doc.of()));
    }

    @Test
    void functionCopiesValuesAndEvaluatesArgumentExpressions() {
        AggregationJavaScript.withEnabled(() -> {
            assertEquals(Doc.of("text", TEXT, "key", "a", "v", 2.0, "bothNull", true), run(projection()).get(0).get("out"));
            var data = Doc.of("args", List.of(Doc.of("x", 5)));
            var expr = Expr.function("function(d){return ++d.x}", Expr.field("args"));
            assertEquals(6.0, expr.evaluate(data));
            assertEquals(6.0, Expr.parse(expr.toQueryObject()).evaluate(data));
            assertEquals(List.of(Doc.of("x", 5)), data.get("args"));
            assertNull(Expr.function("function(){return null}").evaluate(data));
            var date = new Date(12345);
            assertEquals(date, Expr.function("function(d){return d}", List.of(Expr.date(date))).evaluate(data));
            return null;
        });
    }

    @Test
    void objectIdsRoundTripLikeServerSideJavaScript() {
        var morphiumId = new MorphiumId();
        var bsonId = new ObjectId();
        var data = Doc.of("_id", morphiumId, "other", bsonId);
        AggregationJavaScript.withEnabled(() -> {
            var described = Expr.function("function(id, other) { return {id: id, str: id.str, text: id.toString(), "
                + "same: id.equals(ObjectId(id.str)), differs: id.equals(other), ts: id.getTimestamp(), "
                + "isOid: id instanceof ObjectId, frozen: Object.isFrozen(id)}; }",
                List.of(Expr.field("_id"), Expr.field("other"))).evaluate(data);
            var map = (Map<?, ?>) described;
            assertEquals(List.of("id", "str", "text", "same", "differs", "ts", "isOid", "frozen"), new ArrayList<>(map.keySet()));
            assertEquals(morphiumId, map.get("id"));
            assertEquals(morphiumId.toString(), map.get("str"));
            assertEquals("ObjectId(\"" + morphiumId + "\")", map.get("text"));
            assertEquals(true, map.get("same"));
            assertEquals(false, map.get("differs"));
            assertEquals(true, map.get("isOid"));
            assertEquals(true, map.get("frozen"));
            assertInstanceOf(Date.class, map.get("ts"));
            assertEquals(new MorphiumId(bsonId.toHexString()),
                Expr.function("function(o) { return o; }", List.of(Expr.field("other"))).evaluate(data));
            assertInstanceOf(MorphiumId.class, Expr.function("function() { return new ObjectId(); }").evaluate(data));
            assertEquals(139, assertThrows(MorphiumDriverException.class,
                () -> Expr.function("function() { return ObjectId('nope'); }").evaluate(data)).getMongoCode());
            return null;
        });
    }

    @Test
    void initializesPerKeyAndPerFieldAndFinalizesOnce() {
        var result = AggregationJavaScript.withEnabled(() -> run(group(accumulator())));
        assertEquals(2, result.size());
        assertTrue(result.contains(Doc.of("_id", Doc.of("key", "a"), "out", List.of("a", 17.0), "count", 2.0)));
        assertTrue(result.contains(Doc.of("_id", Doc.of("key", "b"), "out", List.of("b", 11.0), "count", 1.0)));
    }

    @Test
    void bucketKeepsNullStateBetweenDocuments() {
        assertEquals(List.of(Doc.of("_id", 1, "state", 2.0), Doc.of("_id", 3, "state", null)),
            AggregationJavaScript.withEnabled(() -> run(bucket())));
    }

    @Test
    void rawAggregateCommandUsesScopedJavaScript() throws Exception {
        var driver = new InMemoryDriver();
        try {
            driver.connect();
            new InsertMongoCommand(driver).setDb("js_test").setColl("cases").setDocuments(INPUT).execute();
            var cmd = new AggregateMongoCommand(driver).setDb("js_test").setColl("cases")
                .setPipeline(List.of(group(accumulator())));
            var rows = AggregationJavaScript.withEnabled(cmd::execute);
            assertEquals(2, rows.size());
            assertTrue(rows.contains(Doc.of("_id", Doc.of("key", "a"), "out", List.of("a", 17.0), "count", 2.0)));
        } finally {
            driver.close();
        }
    }

    private static Map<Integer, Doc> errors() {
        Doc missingMerge = accumulator();
        missingMerge.remove("merge");
        Doc missingInitWithBadLang = accumulator().add("lang", 1);
        missingInitWithBadLang.remove("init");
        return Map.ofEntries(
            Map.entry(31266, project("$v", "function(x){return x}")),
            Map.entry(31419, Doc.of("$project", Doc.of("out", Doc.of("$function", Doc.of("body", "function(){}", "args", List.of(), "lang", "py"))))),
            Map.entry(139, project(List.of(), "function(){throw Error('bad input')}")),
            Map.entry(4544702, group(accumulator().add("finalize", 5))),
            Map.entry(4544703, Doc.of("$group", Doc.of("_id", null, "out", Doc.of("$accumulator", "function(){}")))),
            // A bad field is reported before a missing one, as in mongod.
            Map.entry(4544704, group(missingInitWithBadLang)),
            Map.entry(4544705, group(accumulator().add("lang", "py"))),
            Map.entry(4544706, group(accumulator().add("extra", 1))),
            Map.entry(4544709, group(missingMerge)),
            Map.entry(4544711, group(accumulator().add("initArgs", 3))),
            Map.entry(4544712, group(accumulator().add("accumulateArgs", "$v"))));
    }

    @Test
    void reportsCommandErrors() {
        AggregationJavaScript.withEnabled(() -> {
            errors().forEach((code, stage) ->
                assertEquals(code, assertThrows(MorphiumDriverException.class, () -> run(stage)).getMongoCode()));
            assertEquals(139, assertThrows(MorphiumDriverException.class,
                () -> run(group(accumulator().add("finalize", "function(){throw Error('bad state')}")))).getMongoCode());
            return null;
        });
    }

    // $documents supplies identical inputs without creating or changing any collections.
    @Test
    @EnabledIfSystemProperty(named = "morphium.jsParityUri", matches = ".+")
    void compareWithMongod() {
        try (var client = MongoClients.create(System.getProperty("morphium.jsParityUri"))) {
            var db = client.getDatabase("test");
            var input = new Document("$documents", INPUT);
            AggregationJavaScript.withEnabled(() -> {
                for (Doc stage : List.of(projection(), group(accumulator()), bucket())) {
                    var expected = db.aggregate(List.of(input, new Document(stage))).into(new ArrayList<>());
                    var actual = run(stage);
                    assertEquals(expected.size(), actual.size());
                    assertEquals(new HashSet<>(expected), new HashSet<>(actual));
                }
                errors().forEach((code, stage) -> {
                    var error = assertThrows(MongoException.class, () -> db.aggregate(List.of(input, new Document(stage))).first());
                    assertEquals(error.getCode(), assertThrows(MorphiumDriverException.class, () -> run(stage)).getMongoCode());
                });
                return null;
            });
        }
    }
}
