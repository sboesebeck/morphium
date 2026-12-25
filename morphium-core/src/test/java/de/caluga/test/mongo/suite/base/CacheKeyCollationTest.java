package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.DefaultReadPreference;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@Tag("core")
public class CacheKeyCollationTest extends MultiDriverTestBase {

    @Entity
    @NoCache
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class CollationItem {
        @Id
        public MorphiumId id;
        public String s;

        public CollationItem() {
        }

        public CollationItem(String s) {
            this.s = s;
        }
    }

    private static void resetFixture(Morphium m) {
        m.dropCollection(CollationItem.class);
        TestUtils.waitForConditionToBecomeTrue(10000, "collection not deleted", () -> !m.exists(CollationItem.class));
        m.store(new CollationItem("A"));
        m.store(new CollationItem("a"));
        m.store(new CollationItem("b"));
        TestUtils.waitForConditionToBecomeTrue(15000, "objects not persisted",
            () -> m.createQueryFor(CollationItem.class).countAll() == 3);
    }

    private static Collation secondary() {
        return new Collation().locale("en").strength(Collation.Strength.SECONDARY);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getFindCmdSendsCollationForGet(Morphium m) {
        resetFixture(m);
        CollationItem got = m.createQueryFor(CollationItem.class).setCollation(secondary()).f("s").eq("a").get();
        assertNotNull(got, "a document matches");
        assertEquals("A", got.s, "get() with a strength 2 collation returns the first matching document A");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getFindCmdSendsCollationForIdList(Morphium m) {
        resetFixture(m);
        List<Object> ids = m.createQueryFor(CollationItem.class).setCollation(secondary()).f("s").eq("a").idList();
        assertEquals(2, ids.size(), "idList() with a strength 2 collation returns the ids of A and a");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getFindCmdSendsCollationForAsMapList(Morphium m) {
        resetFixture(m);
        List<java.util.Map<String, Object>> rows = m.createQueryFor(CollationItem.class).setCollation(secondary()).f("s").eq("a").asMapList();
        assertEquals(2, rows.size(), "asMapList() with a strength 2 collation returns A and a");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getFindCmdSendsCollationForIterator(Morphium m) {
        resetFixture(m);
        List<String> got = new ArrayList<>();
        for (CollationItem item : m.createQueryFor(CollationItem.class).setCollation(secondary()).f("s").eq("a").asIterable()) {
            got.add(item.s);
        }
        assertEquals(2, got.size(), "asIterable() with a strength 2 collation iterates over A and a");
    }
}
