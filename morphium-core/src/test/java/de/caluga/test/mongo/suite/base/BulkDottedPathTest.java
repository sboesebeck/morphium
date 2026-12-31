package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.bulk.MorphiumBulkContext;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** #664: a bulk update translates the names inside a dotted path as Query.set() and its siblings do */
@Tag("core")
public class BulkDottedPathTest extends MultiDriverTestBase {

    @Embedded
    public static class Child {
        public String plainColor;
        public String otherColor;
        public Integer plainCount;
        public List<Integer> plainList;
    }

    @Entity
    @NoCache
    @WriteBuffer(size = 100, timeout = 600000)
    public static class Holder {
        @Id
        public String id;
        public Child child;
        public List<Child> children;
    }

    private static Holder store(Morphium m) {
        Holder h = new Holder();
        h.id = "h";
        h.child = new Child();
        h.child.plainColor = "red";
        h.child.plainCount = 5;
        h.child.plainList = new ArrayList<>(List.of(1));
        h.children = new ArrayList<>(List.of(new Child()));
        h.children.get(0).plainCount = 1;
        m.getConfig().writerSettings().getWriter().store(h, m.getMapper().getCollectionName(Holder.class), null);
        return h;
    }

    private static Query<Holder> holders(Morphium m) {
        return m.createQueryFor(Holder.class).f("id").eq("h");
    }

    private static Map<?, ?> child(Morphium m) {
        return (Map<?, ?>) holders(m).asMapList().get(0).get("child");
    }

    private static Map<?, ?> firstOfChildren(Morphium m) {
        return (Map<?, ?>) ((List<?>) holders(m).asMapList().get(0).get("children")).get(0);
    }

    private static int num(Object o) {
        return ((Number) o).intValue();
    }

    private static void bulk(Morphium m, Consumer<MorphiumBulkContext<Holder>> requests) throws Exception {
        MorphiumBulkContext<Holder> ctx = m.createBulkRequestContext(Holder.class, false);
        requests.accept(ctx);
        ctx.runBulk();
        Thread.sleep(50);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void updatesOfADottedPathHitTheStoredName(Morphium m) throws Exception {
        try (m) {
            store(m);
            bulk(m, b -> b.addSetRequest(holders(m), "child.plainColor", "blue", false, false));
            assertEquals("blue", child(m).get("plain_color"), "set");

            store(m);
            bulk(m, b -> b.addIncRequest(holders(m), "child.plainCount", 2, false, false));
            assertEquals(7, num(child(m).get("plain_count")), "inc");

            store(m);
            bulk(m, b -> b.addUnsetRequest(holders(m), "child.plainColor", "", false, false));
            assertEquals(false, child(m).containsKey("plain_color"), "unset");

            store(m);
            bulk(m, b -> b.addPushRequest(holders(m), "child.plainList", 2, false, false));
            assertEquals(List.of(1, 2), ((List<?>) child(m).get("plain_list")).stream().map(BulkDottedPathTest::num).toList(), "push");

            store(m);
            bulk(m, b -> b.addMinRequest(holders(m), "child.plainCount", 3, false, false));
            assertEquals(3, num(child(m).get("plain_count")), "min");

            store(m);
            bulk(m, b -> b.addRenameRequest(holders(m), "child.plainColor", "child.otherColor", false, false));
            assertEquals("red", child(m).get("other_color"), "rename target");
            assertEquals(false, child(m).containsKey("plain_color"), "rename source");

            for (String javaName : List.of("plainColor", "otherColor", "plainCount", "plainList")) {
                assertEquals(false, child(m).containsKey(javaName), javaName);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storedNamesAndPositionalPathsStayAsTheyAre(Morphium m) throws Exception {
        try (m) {
            store(m);
            bulk(m, b -> b.addSetRequest(holders(m), "child.plain_color", "blue", false, false));
            assertEquals("blue", child(m).get("plain_color"));

            bulk(m, b -> b.addIncRequest(holders(m), "children.0.plain_count", 1, false, false));
            assertEquals(2, num(firstOfChildren(m).get("plain_count")), "index");
            bulk(m, b -> b.addIncRequest(holders(m), "children.$[].plain_count", 1, false, false));
            assertEquals(3, num(firstOfChildren(m).get("plain_count")), "$[]");
            bulk(m, b -> b.addIncRequest(holders(m).f("children.plain_count").eq(3), "children.$.plain_count", 1, false, false));
            assertEquals(4, num(firstOfChildren(m).get("plain_count")), "$");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBufferedWriterHitsTheStoredName(Morphium m) throws Exception {
        try (m) {
            MorphiumWriter w = m.getConfig().writerSettings().getBufferedWriter();
            store(m);
            w.set(holders(m), Map.of("child.plainColor", "blue"), false, false, null);
            w.inc(holders(m), "child.plainCount", 2, false, false, null);
            w.pushPull(de.caluga.morphium.MorphiumStorageListener.UpdateTypes.PUSH, holders(m), "child.plainList", 2, false, false, null);
            w.flush();
            TestUtils.waitForConditionToBecomeTrue(10000, "buffer not empty", () -> w.writeBufferCount() == 0);
            Thread.sleep(50);
            assertEquals("blue", child(m).get("plain_color"));
            assertEquals(7, num(child(m).get("plain_count")));
            assertEquals(2, ((List<?>) child(m).get("plain_list")).size());

            w.unset(holders(m), null, false, "child.plainColor");
            w.flush();
            TestUtils.waitForConditionToBecomeTrue(10000, "buffer not empty", () -> w.writeBufferCount() == 0);
            Thread.sleep(50);
            assertEquals(false, child(m).containsKey("plain_color"));
            assertEquals(false, child(m).containsKey("plainColor"));
        }
    }
}
