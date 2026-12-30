package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageListener.UpdateTypes;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * GH-653: the buffered writer refuses a negative limit of an update or delete as the direct writer does, also without multiple. The calls go to the buffered writer
 * itself: with the InMemoryDriver, Morphium does not route them there on its own.
 */
@Tag("core")
public class BufferedWriterNegativeLimitTest extends MultiDriverTestBase {

    private enum Field {
        n
    }

    @Entity(collectionName = "buffered_negative_limit")
    @NoCache
    @WriteBuffer(timeout = 100000, size = 1000)
    public static class Item {
        @Id
        public String id;
        public Integer n;
        public List<String> tags;
    }

    private interface Write {
        void run(MorphiumWriter w, Query<Item> q, boolean multiple);
    }

    private static Map<String, Write> writes() {
        Map<String, Write> ret = new LinkedHashMap<>();
        ret.put("set", (w, q, multiple) -> w.set(q, Map.of("n", 2), false, multiple, null));
        ret.put("inc", (w, q, multiple) -> w.inc(q, "n", 1, false, multiple, null));
        ret.put("inc(map)", (w, q, multiple) -> w.inc(q, Map.of("n", (Number) 1), false, multiple, null));
        ret.put("pushPull", (w, q, multiple) -> w.pushPull(UpdateTypes.PUSH, q, "tags", "x", false, multiple, null));
        ret.put("pushPullAll", (w, q, multiple) -> w.pushPullAll(UpdateTypes.PUSH, q, "tags", List.of("x"), false, multiple, null));
        ret.put("unset", (w, q, multiple) -> w.unset(q, "n", multiple, null));
        ret.put("unset(String...)", (w, q, multiple) -> w.unset(q, null, multiple, "n"));
        ret.put("unset(Enum...)", (w, q, multiple) -> w.unset(q, null, multiple, Field.n));
        ret.put("remove(multiple)", (w, q, multiple) -> w.remove(q, multiple, null));
        ret.put("remove", (w, q, multiple) -> w.remove(q, null));
        return ret;
    }

    private static Query<Item> query(Morphium m, int limit) {
        return m.createQueryFor(Item.class).f("_id").eq("1").limit(limit);
    }

    private static MorphiumWriter seed(Morphium m) throws Exception {
        MorphiumWriter w = m.getConfig().writerSettings().getBufferedWriter();
        assertThat(w).isInstanceOf(BufferedMorphiumWriterImpl.class);
        // not clearCollection: for a @WriteBuffer class that is queued, too (the InMemoryDriver does not buffer)
        m.getConfig().writerSettings().getWriter().remove(m.createQueryFor(Item.class), null);
        Item i = new Item();
        i.id = "1";
        i.n = 1;
        i.tags = new ArrayList<>();
        m.getConfig().writerSettings().getWriter().store(i, null, null);
        Thread.sleep(100);
        return w;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aNegativeLimitIsRefusedByEveryMethod(Morphium m) throws Exception {
        try (m) {
            MorphiumWriter w = seed(m);
            List<Map<String, Object>> before = m.createQueryFor(Item.class).asMapList();
            List<String> accepted = new ArrayList<>();

            for (Map.Entry<String, Write> e : writes().entrySet()) {
                for (boolean multiple : new boolean[] {false, true}) {
                    try {
                        e.getValue().run(w, query(m, -1), multiple);
                        accepted.add(e.getKey() + ", multiple " + multiple);
                    } catch (IllegalArgumentException refused) {
                        assertThat(refused).hasMessage("The limit of an update or delete must not be negative, got -1");
                    }
                }
            }

            assertThat(accepted).isEmpty();
            assertThat(w.writeBufferCount()).isZero();
            assertThatThrownBy(() -> w.explainRemove(ExplainVerbosity.queryPlanner, query(m, -1))).isInstanceOf(IllegalArgumentException.class);
            w.flush();
            Thread.sleep(100);
            assertThat(m.createQueryFor(Item.class).asMapList()).isEqualTo(before);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theLimitsZeroAndOneAreWrittenAsBefore(Morphium m) throws Exception {
        try (m) {
            for (int limit : new int[] {0, 1}) {
                for (Map.Entry<String, Write> e : writes().entrySet()) {
                    for (boolean multiple : new boolean[] {false, true}) {
                        MorphiumWriter w = seed(m);
                        String name = e.getKey() + ", limit " + limit + ", multiple " + multiple;
                        List<Map<String, Object>> before = m.createQueryFor(Item.class).asMapList();
                        e.getValue().run(w, query(m, limit), multiple);
                        assertThat(w.writeBufferCount()).as(name).isEqualTo(1);
                        w.flush();
                        TestUtils.waitForConditionToBecomeTrue(10000, name + " was not written",
                            () -> !m.createQueryFor(Item.class).asMapList().equals(before));
                    }
                }
            }
        }
    }
}
