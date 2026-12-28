package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.annotations.Property;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** GH-606: updateUsingFields writes a @Reference as store() does, and calls the callback exactly once. */
@Tag("core")
public class UpdateUsingFieldsReferenceCallbackTest extends MultiDriverTestBase {

    @Entity(collectionName = "uuftarget")
    @NoCache
    public static class Target {
        @Id
        public MorphiumId id;
        public String name;

        public Target() {
        }

        Target(String name) {
            this.name = name;
        }
    }

    @Entity(collectionName = "uufsource")
    @NoCache
    public static class Source {
        @Id
        public String id;
        @Index(options = "unique:1")
        public String uniq;
        @Reference
        public Target single;
        @Reference(lazyLoading = true)
        public Target lazy;
        @Reference(fieldName = "stored_ref")
        public Target renamed;
        @Reference
        public List<Target> list;
        @Reference
        public Map<String, Target> map;
        @Reference(automaticStore = false)
        public Target manual;
        @Reference(automaticStore = false)
        public List<Target> manualList;
        @Property(fieldName = "other")
        public String text;
    }

    private static final String[] REFERENCES = {"single", "lazy", "renamed", "list", "map", "manual", "manualList"};

    private interface Update {
        void run(Morphium m, Source s, String... fields);
    }

    private static Map<String, Update> writers() {
        Map<String, Update> ret = new LinkedHashMap<>();
        ret.put("direct", (m, s, f) -> m.updateUsingFields(s, f));
        ret.put("buffered", (m, s, f) -> m.getConfig().writerSettings().getBufferedWriter().updateUsingFields(s, null, null, f));
        return ret;
    }

    private static Source source(String id) {
        Source s = new Source();
        s.id = id;
        s.uniq = "u" + id;
        return s;
    }

    private static Target stored(Morphium m, String name) {
        Target t = new Target(name);
        m.store(t);
        return t;
    }

    private static void fill(Source s, Target a, Target b) {
        s.single = a;
        s.lazy = b;
        s.renamed = a;
        s.list = new ArrayList<>(List.of(a, b));
        s.map = new LinkedHashMap<>(Map.of("x", a, "y", b));
        s.manual = b;
        s.manualList = new ArrayList<>(List.of(b));
    }

    private static Map<String, Object> raw(Morphium m, String id) throws Exception {
        Thread.sleep(150);
        Map<String, Object> ret = new LinkedHashMap<>(m.createQueryFor(Source.class).f("_id").eq(id).asMapList().get(0));
        ret.remove("_id");
        ret.remove("uniq");
        return ret;
    }

    private static void clear(Morphium m) throws Exception {
        m.clearCollection(Source.class);
        m.clearCollection(Target.class);
        m.ensureIndicesFor(Source.class);
        Thread.sleep(100);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aReferenceIsWrittenAsStoreWritesIt(Morphium m) throws Exception {
        try (m) {
            for (var w : writers().entrySet()) {
                clear(m);
                Target a = stored(m, "a");
                Target b = stored(m, "b");
                Source expected = source("expected");
                fill(expected, a, b);
                m.store(expected);
                Source s = source("1");
                fill(s, b, a);
                m.store(s);
                fill(s, a, b);
                w.getValue().run(m, s, REFERENCES);
                assertThat(raw(m, "1")).as(w.getKey()).isEqualTo(raw(m, "expected"));

                // read through lazy proxies and write again
                Source read = m.createQueryFor(Source.class).f("_id").eq("1").get();
                fill(s, b, a);
                w.getValue().run(m, s, REFERENCES); // something else, writing the same values counts as "not updated"
                Thread.sleep(150);
                w.getValue().run(m, read, REFERENCES);
                assertThat(raw(m, "1")).as(w.getKey() + ", read and written again").isEqualTo(raw(m, "expected"));

                Source empty = source("expectedNull");
                m.store(empty);
                for (String f : REFERENCES) {
                    Source.class.getField(f).set(s, null);
                }
                w.getValue().run(m, s, REFERENCES);
                assertThat(raw(m, "1")).as(w.getKey() + ", null").isEqualTo(raw(m, "expectedNull"));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anUnstoredReferenceIsStoredOrRefused(Morphium m) throws Exception {
        try (m) {
            for (var w : writers().entrySet()) {
                clear(m);
                Source s = source("1");
                m.store(s);
                s.single = new Target("single");
                s.list = new ArrayList<>(List.of(new Target("list")));
                s.map = new LinkedHashMap<>(Map.of("k", new Target("map")));
                w.getValue().run(m, s, "single", "list", "map");
                Thread.sleep(150);
                assertThat(m.createQueryFor(Target.class).countAll()).as(w.getKey()).isEqualTo(3);
                Source read = m.createQueryFor(Source.class).f("_id").eq("1").get();
                assertThat(read.single.name).isEqualTo("single");
                assertThat(read.list.get(0).name).isEqualTo("list");
                assertThat(read.map.get("k").name).isEqualTo("map");
                Map<String, Object> before = raw(m, "1");

                s.manual = new Target("manual");
                assertThatThrownBy(() -> w.getValue().run(m, s, "manual")).as(w.getKey()).hasMessageContaining("automaticStore");
                s.manualList = new ArrayList<>(List.of(new Target("manualList")));
                assertThatThrownBy(() -> w.getValue().run(m, s, "manualList")).as(w.getKey()).hasMessageContaining("automaticStore");
                assertThat(raw(m, "1")).isEqualTo(before);
            }
        }
    }

    private static class Counter implements AsyncOperationCallback<Source> {
        final AtomicInteger succeeded = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();
        boolean throwing;

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<Source> q, long duration, List<Source> result, Source entity, Object... param) {
            succeeded.incrementAndGet();

            if (throwing) {
                throw new IllegalStateException("callback throws");
            }
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<Source> q, long duration, String error, Throwable t, Source entity, Object... param) {
            failed.incrementAndGet();
        }
    }

    private static void expect(String what, int succeeded, int failed, Consumer<Counter> call) throws Exception {
        expect(new Counter(), what, succeeded, failed, call);
    }

    private static void expect(Counter c, String what, int succeeded, int failed, Consumer<Counter> call) throws Exception {
        call.accept(c);
        long end = System.currentTimeMillis() + 5000;

        while (c.succeeded.get() + c.failed.get() == 0 && System.currentTimeMillis() < end) {
            Thread.sleep(20);
        }

        Thread.sleep(300);
        assertThat(List.of(c.succeeded.get(), c.failed.get())).as(what + " [succeeded, failed]").containsExactly(succeeded, failed);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theCallbackIsCalledExactlyOnce(Morphium m) throws Exception {
        try (m) {
            clear(m);
            Source s = source("1");
            m.store(s);
            Source other = source("2");
            m.store(other);
            Source missing = source("nothing");
            missing.text = "x";
            Source refused = source("1");
            refused.manual = new Target("unstored");
            Source duplicate = source("1");
            duplicate.uniq = other.uniq;
            s.text = "changed";

            expect("success", 1, 0, c -> m.updateUsingFields(s, c, "text"));
            assertThat(raw(m, "1").get("other")).isEqualTo("changed");
            expect("nothing updated", 0, 1, c -> m.updateUsingFields(missing, c, "text"));
            expect("refused", 0, 1, c -> m.updateUsingFields(refused, c, "manual"));
            expect("duplicate key", 0, 1, c -> m.updateUsingFields(duplicate, c, "uniq"));
            expect("no fields", 1, 0, c -> m.updateUsingFields(s, c, new String[0]));
            Source fresh = new Source();
            fresh.uniq = "fresh";
            fresh.text = "new";
            fresh.id = null;
            var writer = m.getConfig().writerSettings().getAsyncWriter();
            s.text = "async";
            expect("async writer", 1, 0, c -> writer.updateUsingFields(s, null, c, "other"));
            Counter throwing = new Counter();
            throwing.throwing = true;
            s.text = "again";
            expect(throwing, "a callback that throws is not called again", 1, 0, c -> m.updateUsingFields(s, c, "text"));

            var buffered = m.getConfig().writerSettings().getBufferedWriter();
            s.text = "buffered";
            expect("buffered success", 1, 0, c -> buffered.updateUsingFields(s, null, c, "other"));
            expect("buffered refused", 0, 1, c -> buffered.updateUsingFields(refused, null, c, "manual"));
            expect("buffered duplicate key", 0, 1, c -> buffered.updateUsingFields(duplicate, null, c, "uniq"));

            assertThatThrownBy(() -> m.updateUsingFields(missing, "text")).hasMessageContaining("not updated");
            assertThatThrownBy(() -> m.updateUsingFields(refused, "manual")).hasMessageContaining("automaticStore");
            assertThatThrownBy(() -> m.updateUsingFields(duplicate, "uniq")).hasMessageContaining("E11000");
            assertThatThrownBy(() -> buffered.updateUsingFields(refused, null, null, "manual")).hasMessageContaining("automaticStore");
        }
    }

    @Entity(collectionName = "uufnew")
    @NoCache
    public static class Fresh {
        @Id
        public MorphiumId id;
        public String text;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theCallbackOfANewEntityIsCalledOnce(Morphium m) throws Exception {
        try (m) {
            m.clearCollection(Fresh.class);
            Fresh f = new Fresh();
            f.text = "new";
            AtomicInteger calls = new AtomicInteger();
            m.updateUsingFields(f, new AsyncOperationCallback<Fresh>() {
                @Override
                public void onOperationSucceeded(AsyncOperationType type, Query<Fresh> q, long duration, List<Fresh> result, Fresh entity, Object... param) {
                    calls.incrementAndGet();
                }

                @Override
                public void onOperationError(AsyncOperationType type, Query<Fresh> q, long duration, String error, Throwable t, Fresh entity, Object... param) {
                    calls.addAndGet(100);
                }
            }, "text");
            Thread.sleep(700);
            assertThat(calls.get()).isEqualTo(1);
            assertThat(m.createQueryFor(Fresh.class).countAll()).isEqualTo(1);
        }
    }
}
