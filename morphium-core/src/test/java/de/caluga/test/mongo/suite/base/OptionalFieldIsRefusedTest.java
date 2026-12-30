package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Optional;
import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-147: {@code Optional} is not a stored form. A field holding one used to pass the mapper and fail in the
 * driver ("Error sending Request ... Unhandled Data type: java.util.Optional") without naming class or field.
 * The mapper refuses it now and names both.
 */
@Tag("core")
public class OptionalFieldIsRefusedTest extends MultiDriverTestBase {

    @Entity
    @NoCache
    public static class WithOptional {
        @Id
        public MorphiumId id;
        public String name;
        public Optional<String> opt;
    }

    @Entity
    @NoCache
    public static class WithOptionalInt {
        @Id
        public MorphiumId id;
        public OptionalInt count;
    }

    @Embedded
    public static class Inner {
        public Optional<String> inner;
    }

    @Entity
    @NoCache
    public static class WithInner {
        @Id
        public MorphiumId id;
        public Inner inner;
    }

    @Entity
    @NoCache
    public static class OptionalNotSet {
        @Id
        public MorphiumId id;
        public String name;
        public Optional<String> opt;
    }

    private static String chain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (Throwable c = t; c != null && sb.length() < 4000; c = c.getCause()) {
            sb.append(c.getClass().getSimpleName()).append(": ").append(c.getMessage()).append(" | ");
        }
        return sb.toString();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void storingAnOptionalNamesClassAndField(Morphium m) throws Exception {
        m.dropCollection(WithOptional.class);
        WithOptional o = new WithOptional();
        o.name = "n";
        o.opt = Optional.of("x");
        Exception ex = assertThrows(Exception.class, () -> m.store(o));
        String msg = chain(ex);
        assertTrue(msg.contains("WithOptional") && msg.contains("opt") && msg.contains("Optional"), msg);
        assertEquals(0, m.createQueryFor(WithOptional.class).countAll());

        o.opt = Optional.empty();
        msg = chain(assertThrows(Exception.class, () -> m.store(o)));
        assertTrue(msg.contains("WithOptional") && msg.contains("opt"), msg);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theMapperRefusesItWithoutADriver(Morphium m) throws Exception {
        WithOptional o = new WithOptional();
        o.opt = Optional.of("x");
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> m.getMapper().serialize(o));
        assertTrue(ex.getMessage().contains(WithOptional.class.getName()) && ex.getMessage().contains("opt"), ex.getMessage());

        WithOptionalInt oi = new WithOptionalInt();
        oi.count = OptionalInt.of(3);
        ex = assertThrows(IllegalArgumentException.class, () -> m.getMapper().serialize(oi));
        assertTrue(ex.getMessage().contains("count"), ex.getMessage());

        WithInner wi = new WithInner();
        wi.inner = new Inner();
        wi.inner.inner = Optional.of("y");
        ex = assertThrows(IllegalArgumentException.class, () -> m.getMapper().serialize(wi));
        assertTrue(ex.getMessage().contains("Inner") && ex.getMessage().contains("inner"), ex.getMessage());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anOptionalFieldThatIsNotSetStillStores(Morphium m) throws Exception {
        m.dropCollection(OptionalNotSet.class);
        OptionalNotSet o = new OptionalNotSet();
        o.name = "n";
        m.store(o);
        assertNotNull(m.createQueryFor(OptionalNotSet.class).f("name").eq("n").get());
    }
}
