package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Property;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.query.Query;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code Query.f()} keeps the segments of a path behind a Java array, as it does behind a list. */
@Tag("core")
public class QueryArrayPathTest extends MultiDriverTestBase {

    @Embedded
    public static class Part {
        private String name;
    }

    @Embedded
    public static class Box {
        private Part[] parts;
    }

    @Entity
    @NoCache
    public static class Holder {
        @Id
        private String id;
        @Property(fieldName = "stored_parts")
        private Part[] parts;
        private Box box;
        private String[] tags;
    }

    private static Holder holder(String id, String name) {
        Part part = new Part();
        part.name = name;
        Holder h = new Holder();
        h.id = id;
        h.parts = new Part[] {part};
        h.box = new Box();
        h.box.parts = new Part[] {part};
        h.tags = new String[] {name};
        return h;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aPathBehindAnArrayKeepsItsSegments(Morphium morphium) throws Exception {
        try (Morphium m = morphium) {
            m.dropCollection(Holder.class);
            m.store(holder("a", "x"));
            m.store(holder("b", "y"));

            for (String[] c : new String[][] {{"parts.name", "stored_parts.name"}, {"box.parts.name", "box.parts.name"}, {"tags.0", "tags.0"}, {"parts.0.name", "stored_parts.0.name"}}) {
                Query<Holder> q = m.createQueryFor(Holder.class).f(c[0]).eq("x");
                assertThat(q.toQueryObject()).as(c[0]).isEqualTo(Map.of(c[1], "x"));
                assertThat(q.asList().stream().map(h -> h.id).toList()).as(c[0]).isEqualTo(List.of("a"));
            }

            m.createQueryFor(Holder.class).f("parts.name").eq("x").delete();
            assertThat(m.createQueryFor(Holder.class).asList().stream().map(h -> h.id).toList()).containsExactly("b");
            m.dropCollection(Holder.class);
        }
    }
}
