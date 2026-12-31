package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.MorphiumDriverException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Item 9 of the migration guide: a duplicate key on insert is a {@link MorphiumDriverException} itself, not the
 * cause of a {@code RuntimeException} (the Jakarta Data {@code insertAll} calls {@code insertList(List)}).
 */
@Tag("core")
public class InsertDuplicateKeyExceptionTest extends MultiDriverTestBase {

    @Entity
    @NoCache
    public static class Keyed {
        @Id
        public String id;
        public String name;

        public Keyed() {
        }

        public Keyed(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void insertListRaisesTheDriverExceptionItself(Morphium m) throws Exception {
        m.dropCollection(Keyed.class);
        m.insert(new Keyed("a", "first"));
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
            () -> m.insertList(List.of(new Keyed("b", "x"), new Keyed("a", "dup"))));
        assertTrue(ex.isDuplicateKey(), ex.getMessage());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void insertRaisesTheDriverExceptionItself(Morphium m) throws Exception {
        m.dropCollection(Keyed.class);
        m.insert(new Keyed("a", "first"));
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, () -> m.insert(new Keyed("a", "dup")));
        assertTrue(ex.isDuplicateKey(), ex.getMessage());
        assertEquals(1, m.createQueryFor(Keyed.class).countAll());
    }
}
