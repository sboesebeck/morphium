package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * MOR-126: a {@code Calendar} is stored as a date and read back, in a field, a record component, a list, an array and a typed map. The zone is not stored: it is read in
 * the zone of the JVM.
 */
@Tag("core")
public class CalendarReadBackTest extends MultiDriverTestBase {
    private static final long MILLIS = 1_600_000_000_123L;

    @Entity(collectionName = "cal_doc")
    public static class Doc {
        @Id
        public String id;
        public Calendar when;
        public GregorianCalendar gregorian;
        public List<Calendar> list;
        public Calendar[] array;
        public Map<String, Calendar> map;
    }

    @Embedded
    public record Rec(Calendar when) {
    }

    @Entity(collectionName = "cal_record")
    public static class Holder {
        @Id
        public String id;
        public Rec rec;
    }

    private static Calendar cal(long millis) {
        Calendar c = new GregorianCalendar(TimeZone.getTimeZone("Asia/Tokyo"));
        c.setTimeInMillis(millis);
        return c;
    }

    private static void check(Calendar c, long millis) {
        assertThat(c).isExactlyInstanceOf(GregorianCalendar.class);
        assertThat(c.getTimeInMillis()).isEqualTo(millis);
        assertThat(c.getTimeZone().getID()).isEqualTo(TimeZone.getDefault().getID());
    }

    private static Doc doc() {
        Doc d = new Doc();
        d.id = "1";
        d.when = cal(MILLIS);
        d.gregorian = (GregorianCalendar) cal(MILLIS);
        d.list = new ArrayList<>(List.of(cal(MILLIS), cal(MILLIS + 1)));
        d.array = new Calendar[] {cal(MILLIS)};
        d.map = new LinkedHashMap<>(Map.of("a", cal(MILLIS)));
        return d;
    }

    private static void checkDoc(Doc d) {
        check(d.when, MILLIS);
        check(d.gregorian, MILLIS);
        assertThat(d.list).hasSize(2);
        check(d.list.get(0), MILLIS);
        check(d.list.get(1), MILLIS + 1);
        assertThat(d.array).hasSize(1);
        check(d.array[0], MILLIS);
        check(d.map.get("a"), MILLIS);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void calendarsAreReadBack(Morphium m) throws Exception {
        try (m) {
            m.clearCollection(Doc.class);
            m.clearCollection(Holder.class);
            boolean serialization = m.getConfig().objectMappingSettings().isObjectSerializationEnabled();

            try {
                m.getConfig().objectMappingSettings().setObjectSerializationEnabled(false);
                m.store(doc());
                Holder h = new Holder();
                h.id = "1";
                h.rec = new Rec(cal(MILLIS));
                m.store(h);
                Thread.sleep(100);
                checkDoc(m.createQueryFor(Doc.class).f("_id").eq("1").get());
                check(m.createQueryFor(Holder.class).f("_id").eq("1").get().rec.when(), MILLIS);
                Map<String, Object> raw = m.createQueryFor(Doc.class).asMapList().get(0);
                assertThat(raw.get("when")).isEqualTo(new Date(MILLIS));
                assertThat((List<?>) raw.get("list")).isEqualTo(List.of(new Date(MILLIS), new Date(MILLIS + 1)));
                assertThat((Map<?, ?>) raw.get("map")).isEqualTo(Map.of("a", new Date(MILLIS)));

                // the returned document is read too
                Doc before = m.createQueryFor(Doc.class).f("_id").eq("1").findOneAndUpdate(Map.of("$set", Map.of("when", new Date(MILLIS + 5))), false, true);
                check(before.when, MILLIS + 5);
            } finally {
                m.getConfig().objectMappingSettings().setObjectSerializationEnabled(serialization);
            }
        }
    }

    /** with Java serialization on a calendar was refused in a list (GregorianCalendar is no class that may be a blob); it is the date there too */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void withSerializationOnItIsTheDateToo(Morphium m) throws Exception {
        try (m) {
            boolean serialization = m.getConfig().objectMappingSettings().isObjectSerializationEnabled();

            try {
                m.getConfig().objectMappingSettings().setObjectSerializationEnabled(true);
                m.clearCollection(Doc.class);
                m.store(doc());
                Thread.sleep(100);
                checkDoc(m.createQueryFor(Doc.class).f("_id").eq("1").get());
            } finally {
                m.getConfig().objectMappingSettings().setObjectSerializationEnabled(serialization);
            }
        }
    }
}
