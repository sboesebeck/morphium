package de.caluga.test.morphium;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

/**
 * Started by {@link OptionalGraalJsTest} in a JVM whose class path has no GraalVM jar. Prints one line per step:
 * {@code name|ok|result} or {@code name|fail|exception class|mongo code|message}.
 */
public class NoGraalJsProbe {
    @Entity
    public static class Thing {
        @Id
        public String id;
        public int v;
    }

    private static void step(String name, Callable<?> action) {
        try {
            System.out.println(name + "|ok|" + action.call());
        } catch (Throwable t) {
            Object code = "-";
            String message = String.valueOf(t.getMessage());
            for (Throwable c = t; c != null; c = c.getCause()) {
                if (c instanceof MorphiumDriverException m && m.getMongoCode() != null) {
                    code = m.getMongoCode();
                    message = String.valueOf(m.getMessage());
                    break;
                }
            }
            System.out.println(name + "|fail|" + t.getClass().getName() + "|" + code + "|" + message.replace('\n', ' '));
        }
    }

    private static Object find(Morphium m, Map<String, Object> filter) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null));
        try {
            f.setDb("nograal").setColl(m.getMapper().getCollectionName(Thing.class));
            f.setFilter(filter);
            return f.execute().size();
        } finally {
            f.releaseConnection();
        }
    }

    public static void main(String[] args) throws Exception {
        step("graal", () -> Class.forName("org.graalvm.polyglot.Context"));
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("nograal");
        cfg.driverSettings().setDriverName("InMemDriver");

        try (Morphium m = new Morphium(cfg)) {
            Thing thing = new Thing();
            thing.id = "a";
            thing.v = 1;
            step("store", () -> {
                m.store(thing);
                return "";
            });
            step("find", () -> m.createQueryFor(Thing.class).f("v").eq(1).asList().size());
            step("update", () -> m.createQueryFor(Thing.class).f("v").eq(1).set("v", 2).get("nModified"));
            step("aggregate", () -> m.createAggregator(Thing.class, Map.class)
                    .match(m.createQueryFor(Thing.class)).aggregate().size());
            step("where", () -> m.createQueryFor(Thing.class).where("this.v > 0").asList().size());
            step("whereFaulty", () -> m.createQueryFor(Thing.class).where("this.v >").asList().size());
            step("whereNoString", () -> find(m, Map.of("$where", 5)));
            step("whereOnField", () -> find(m, Map.of("v", Map.of("$where", "1"))));
            step("unknownOperator", () -> find(m, Map.of("v", Map.of("$foo", 1))));
            step("function", () -> Expr.function("function() { return 1; }", List.<Expr>of()).evaluate(new HashMap<>()));
            step("mapReduce", () -> m.mapReduce(Thing.class, "function() { emit(1, this.v); }",
                    "function(k, v) { return 1; }"));
            step("mapReduceCommand", () -> {
                MapReduceCommand c = new MapReduceCommand(m.getDriver().getPrimaryConnection(null));
                c.setDb("nograal").setColl(m.getMapper().getCollectionName(Thing.class));
                c.setMap("function() { emit(1, this.v); }").setReduce("function(k, v) { return 1; }");
                return c.execute();
            });
            step("stillFind", () -> m.createQueryFor(Thing.class).countAll());
        }
        System.exit(0);
    }
}
