package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Timestamp;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * MOR-124: the mapper stores a {@code java.sql.Timestamp} as a long, a raw map (BsonEncoder) as a BSON date. A
 * document written either way is read back as the same Timestamp.
 */
@Tag("core")
public class TimestampReadsBothFormsTest extends MultiDriverTestBase {

    @Entity
    @NoCache
    public static class WithTimestamp {
        @Id
        public MorphiumId id;
        public Timestamp ts;
        public List<Timestamp> list;
    }

    private static final long MILLIS = 1_700_000_123_456L;

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aBsonDateIsReadAsATimestamp(Morphium m) throws Exception {
        Map<String, Object> doc = new HashMap<>();
        doc.put("ts", new Date(MILLIS));
        doc.put("list", List.of(new Date(MILLIS), new Date(MILLIS + 1)));
        WithTimestamp w = m.getMapper().deserialize(WithTimestamp.class, doc);
        assertEquals(new Timestamp(MILLIS), w.ts);
        assertEquals(List.of(new Timestamp(MILLIS), new Timestamp(MILLIS + 1)), w.list);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aLongIsStillReadAsATimestamp(Morphium m) throws Exception {
        Map<String, Object> doc = new HashMap<>();
        doc.put("ts", MILLIS);
        WithTimestamp w = m.getMapper().deserialize(WithTimestamp.class, doc);
        assertEquals(new Timestamp(MILLIS), w.ts);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aStoredTimestampRoundTrips(Morphium m) throws Exception {
        m.dropCollection(WithTimestamp.class);
        WithTimestamp w = new WithTimestamp();
        w.ts = new Timestamp(MILLIS);
        m.store(w);
        assertEquals(new Timestamp(MILLIS), m.createQueryFor(WithTimestamp.class).f("_id").eq(w.id).get().ts);
    }
}
