package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A java.time value in a map that is built by hand (the query or update of a driver command) is stored and compared like the same value written through the mapper, when
 * {@code useBsonDateForJavaTime} is set.
 * <p>
 * The bug was silent: one way wrote the sub-document {@code {type: "instant", seconds, nanos}}, the other asked with a BSON date, and mongod compared a document with a date: an
 * empty result, no error. So every test here writes through ONE way and finds through the OTHER (a raw command writes, {@code createQueryFor} finds; {@code store()} or the
 * update builder writes, the filter of a raw command finds). A test that reads with the code that wrote would prove nothing. Runs against the pooled driver (real MongoDB) and the
 * InMemoryDriver.
 */
@Tag("core")
public class RawJavaTimeFollowsMapperTest extends MultiDriverTestBase {

    private static final Instant T1 = Instant.parse("2026-03-01T10:00:00Z");
    private static final Instant T2 = Instant.parse("2026-03-02T10:00:00Z");
    private static final Instant T3 = Instant.parse("2026-03-03T10:00:00Z");

    @Entity
    public static class TimeDoc {
        @Id
        public MorphiumId id;
        public String name;
        public Instant at;
        public Instant created;
        public Instant hi;
        public LocalDateTime ldt;
        public LocalDate day;
        public LocalTime time;
        public List<Instant> history;
    }

    private static Morphium prepare(Morphium morphium, boolean flag) {
        morphium.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(flag);
        morphium.dropCollection(TimeDoc.class);
        return morphium;
    }

    private static String coll(Morphium m) {
        return m.getMapper().getCollectionName(TimeDoc.class);
    }

    private static TimeDoc stored(Morphium m, String name, Instant at) {
        TimeDoc d = new TimeDoc();
        d.name = name;
        d.at = at;
        m.store(d);
        return d;
    }

    private static List<Map<String, Object>> rawFind(Morphium m, Map<String, Object> filter) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll(m)).setFilter(filter);

        try {
            return f.execute();
        } finally {
            f.releaseConnection();
        }
    }

    private static int rawCount(Morphium m, Map<String, Object> filter) throws Exception {
        CountMongoCommand c = new CountMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll(m)).setQuery(filter);

        try {
            return c.getCount();
        } finally {
            c.releaseConnection();
        }
    }

    private static Map<String, Object> findAndModify(Morphium m, Map<String, Object> query, Map<String, Object> update, boolean upsert) throws Exception {
        FindAndModifyMongoCommand c = new FindAndModifyMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll(m)).setQuery(query).setUpdate(update).setUpsert(upsert).setNewFlag(true);

        try {
            return c.execute();
        } finally {
            c.releaseConnection();
        }
    }

    // ---- 1. a raw command writes, the mapper finds ---------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rawUpsertIsFoundByTheMapperQuery(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            // $set, $setOnInsert and $max, all with an Instant, through an upsert
            Map<String, Object> result = findAndModify(morphium, Doc.of("name", "a"), Doc.of("$set", Doc.of("at", T1), "$setOnInsert", Doc.of("created", T1), "$max", Doc.of("hi", T2)), true);
            assertNotNull(result);

            // what is stored is a BSON date, not the sub-document
            Map<String, Object> raw = rawFind(morphium, Doc.of("name", "a")).get(0);
            assertEquals(Date.from(T1), raw.get("at"));
            assertEquals(Date.from(T1), raw.get("created"));
            assertEquals(Date.from(T2), raw.get("hi"));

            // the mapper finds it, by every comparison
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("at").eq(T1).countAll());
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("at").gte(T1).countAll());
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("at").lt(T2).countAll());
            assertEquals(0, morphium.createQueryFor(TimeDoc.class).f("at").gt(T1).countAll());
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("created").eq(T1).countAll());
            assertEquals(T2, morphium.createQueryFor(TimeDoc.class).f("name").eq("a").get().hi);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rawMaxAndMinKeepTheOrderOfDates(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            stored(morphium, "a", T2);
            // $max with a LATER instant moves the value, with an EARLIER one it does not; $min the other way round. Against a sub-document this would compare a document with a date.
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$max", Doc.of("at", T3)), false);
            assertEquals(T3, morphium.createQueryFor(TimeDoc.class).f("name").eq("a").get().at);
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$max", Doc.of("at", T1)), false);
            assertEquals(T3, morphium.createQueryFor(TimeDoc.class).f("name").eq("a").get().at);
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$min", Doc.of("at", T1)), false);
            assertEquals(T1, morphium.createQueryFor(TimeDoc.class).f("name").eq("a").get().at);
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$min", Doc.of("at", T3)), false);
            assertEquals(T1, morphium.createQueryFor(TimeDoc.class).f("name").eq("a").get().at);
        }
    }

    // ---- 2. the mapper writes, the filter of a raw command finds ---------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rawFilterFindsWhatStoreWrote(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            stored(morphium, "a", T1);
            stored(morphium, "b", T2);
            stored(morphium, "c", T3);

            assertEquals(List.of("b"), names(rawFind(morphium, Doc.of("at", T2))));
            assertEquals(List.of("a", "c"), names(rawFind(morphium, Doc.of("at", Doc.of("$ne", T2)))));
            assertEquals(List.of("a"), names(rawFind(morphium, Doc.of("at", Doc.of("$lt", T2)))));
            assertEquals(List.of("a", "b"), names(rawFind(morphium, Doc.of("at", Doc.of("$lte", T2)))));
            assertEquals(List.of("c"), names(rawFind(morphium, Doc.of("at", Doc.of("$gt", T2)))));
            assertEquals(List.of("b", "c"), names(rawFind(morphium, Doc.of("at", Doc.of("$gte", T2)))));
            assertEquals(List.of("a", "c"), names(rawFind(morphium, Doc.of("at", Doc.of("$in", List.of(T1, T3))))));
            assertEquals(List.of("a", "c"), names(rawFind(morphium, Doc.of("$or", List.of(Doc.of("at", T1), Doc.of("at", Doc.of("$gt", T2)))))));
            assertEquals(List.of("b"), names(rawFind(morphium, Doc.of("$and", List.of(Doc.of("at", Doc.of("$gt", T1)), Doc.of("at", Doc.of("$lt", T3)))))));
            // the same filters through Count and Distinct
            assertEquals(2, rawCount(morphium, Doc.of("at", Doc.of("$gte", T2))));
            assertEquals(1, rawCount(morphium, Doc.of("$or", List.of(Doc.of("at", T1), Doc.of("at", T9())))));
            DistinctMongoCommand d = new DistinctMongoCommand(morphium.getDriver().getPrimaryConnection(null)).setDb(morphium.getDatabase()).setColl(coll(morphium)).setKey("name").setQuery(Doc.of("at", Doc.of("$gte", T2)));

            try {
                assertEquals(List.of("b", "c"), d.execute().stream().map(String::valueOf).sorted().toList());
            } finally {
                d.releaseConnection();
            }
        }
    }

    private static Instant T9() {
        return Instant.parse("2030-01-01T00:00:00Z");
    }

    private static List<String> names(List<Map<String, Object>> docs) {
        return docs.stream().map(m -> (String) m.get("name")).sorted().toList();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rawConditionalUpdateHitsWhatTheUpdateBuilderWrote(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            TimeDoc d = stored(morphium, "a", T1);
            // the update builder writes a lease timestamp, a raw conditional update takes over when it has expired
            morphium.createQueryFor(TimeDoc.class).f("name").eq("a").set("hi", T2);
            assertEquals(Date.from(T2), rawFind(morphium, Doc.of("name", "a")).get(0).get("hi"));

            Map<String, Object> notExpired = findAndModify(morphium, Doc.of("name", "a", "hi", Doc.of("$lt", T1)), Doc.of("$set", Doc.of("name", "taken")), false);
            assertTrue(notExpired == null || notExpired.isEmpty(), "a lease that is not expired must not be taken: " + notExpired);
            assertNotNull(findAndModify(morphium, Doc.of("name", "a", "hi", Doc.of("$lt", T3)), Doc.of("$set", Doc.of("name", "taken")), false));
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("name").eq("taken").countAll());
            assertNotNull(d);
        }
    }

    // ---- 3. what stays as it was ---------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aDateInARawMapStaysADate(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$set", Doc.of("at", Date.from(T1))), true);
            assertEquals(Date.from(T1), rawFind(morphium, Doc.of("name", "a")).get(0).get("at"));
            assertEquals(1, rawCount(morphium, Doc.of("at", Date.from(T1))));
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("at").eq(T1).countAll());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void withoutTheSettingARawMapStaysAsItWas(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, false);
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$set", Doc.of("at", T1, "ldt", LocalDateTime.of(2026, 3, 1, 10, 0), "day", LocalDate.of(2026, 3, 1))), true);
            Map<String, Object> raw = rawFind(morphium, Doc.of("name", "a")).get(0);

            if (morphium.getDriver() instanceof de.caluga.morphium.driver.inmem.InMemoryDriver) {
                // the InMemoryDriver keeps the Instant object itself (#336): not what the wire driver stores, and not changed by this setting. The command is untouched all the same.
                assertEquals(T1, raw.get("at"));
            } else {
                // the sub-documents and the long that every version before wrote
                Map<?, ?> at = assertInstanceOf(Map.class, raw.get("at"));
                assertEquals("instant", at.get("type"));
                assertEquals(T1.getEpochSecond(), ((Number) at.get("seconds")).longValue());
                assertEquals(Map.of("sec", LocalDateTime.of(2026, 3, 1, 10, 0).toEpochSecond(ZoneOffset.UTC), "n", 0), toIntNanos(assertInstanceOf(Map.class, raw.get("ldt"))));
                assertEquals(LocalDate.of(2026, 3, 1).toEpochDay(), ((Number) raw.get("day")).longValue());
            }

            // and a raw filter with the same Instant finds it, on both
            assertEquals(1, rawCount(morphium, Doc.of("at", T1)));
        }
    }

    private static Map<String, Object> toIntNanos(Map<?, ?> m) {
        return Map.of("sec", ((Number) m.get("sec")).longValue(), "n", ((Number) m.get("n")).intValue());
    }

    // ---- 4. the other types of java.time -------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void localDateTimeLocalDateAndLocalTimeFollowTheMapperToo(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            LocalDateTime ldt = LocalDateTime.of(2026, 3, 1, 10, 30, 15);
            LocalDate day = LocalDate.of(2026, 3, 1);
            LocalTime time = LocalTime.of(10, 30, 15);
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$set", Doc.of("ldt", ldt, "day", day, "time", time)), true);

            Map<String, Object> raw = rawFind(morphium, Doc.of("name", "a")).get(0);
            assertEquals(Date.from(ldt.toInstant(ZoneOffset.UTC)), raw.get("ldt"));
            assertEquals(Date.from(day.atStartOfDay(ZoneOffset.UTC).toInstant()), raw.get("day"));
            assertEquals(Date.from(time.atDate(LocalDate.ofEpochDay(0)).toInstant(ZoneOffset.UTC)), raw.get("time"));

            // found by the mapper ...
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("ldt").eq(ldt).countAll());
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("day").gte(day).countAll());
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("time").lte(time).countAll());
            // ... and the mapper's write is found by a raw filter
            TimeDoc d = new TimeDoc();
            d.name = "b";
            d.ldt = ldt.plusDays(1);
            d.day = day.plusDays(1);
            d.time = time.plusHours(1);
            morphium.store(d);
            assertEquals(List.of("b"), names(rawFind(morphium, Doc.of("ldt", Doc.of("$gt", ldt), "day", Doc.of("$gt", day), "time", Doc.of("$gt", time)))));
        }
    }

    // ---- 5. reading the answer -----------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theAnswerOfARawCommandReadsIntoAnInstantField(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            Map<String, Object> result = findAndModify(morphium, Doc.of("name", "a"), Doc.of("$set", Doc.of("at", T1)), true);
            TimeDoc fromDate = morphium.getMapper().deserialize(TimeDoc.class, result);
            assertEquals(T1, fromDate.at);

            // a document in the old shape (written without the setting) reads as well
            Map<String, Object> legacy = Doc.of("name", "legacy", "at", Doc.of("type", "instant", "seconds", T2.getEpochSecond(), "nanos", 0));
            assertEquals(T2, morphium.getMapper().deserialize(TimeDoc.class, legacy).at);
        }
    }

    // ---- 6. precision and range ----------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void millisecondsAreKeptAndTheRestIsCutLikeInTheMapper(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            Instant fine = Instant.parse("2026-03-01T10:00:00.123456789Z");
            findAndModify(morphium, Doc.of("name", "raw"), Doc.of("$set", Doc.of("at", fine)), true);
            stored(morphium, "mapped", fine);
            // both ways store the same date: the milliseconds, the 456789 ns are gone
            List<Map<String, Object>> both = rawFind(morphium, Doc.of());
            for (Map<String, Object> d : both) {
                assertEquals(Date.from(fine), d.get("at"), String.valueOf(d.get("name")));
                assertEquals(123, ((Date) d.get("at")).getTime() % 1000);
            }

            // as a comparison value it is cut the same way: $gte 10:00:00.123456789 compares with 10:00:00.123, so the stored millisecond matches ($gt does not).
            // The mapper's query does exactly this, the raw filter has to agree.
            assertEquals(2, rawCount(morphium, Doc.of("at", Doc.of("$gte", fine))));
            assertEquals(2, morphium.createQueryFor(TimeDoc.class).f("at").gte(fine).countAll());
            assertEquals(0, rawCount(morphium, Doc.of("at", Doc.of("$gt", fine))));
            assertEquals(0, morphium.createQueryFor(TimeDoc.class).f("at").gt(fine).countAll());
            assertEquals(2, rawCount(morphium, Doc.of("at", fine)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anInstantOutsideOfTheRangeOfADateIsRefused(Morphium morphium) {
        try (morphium) {
            prepare(morphium, true);
            // the same value is refused by the mapper (Date.from), so the raw command refuses it, too, and does not write anything
            assertThrows(RuntimeException.class, () -> findAndModify(morphium, Doc.of("name", "a"), Doc.of("$set", Doc.of("at", Instant.MAX)), true));
            assertEquals(0, morphium.createQueryFor(TimeDoc.class).countAll());
        }
    }

    // ---- 7. old documents -------------------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void oldSubDocumentsStayReadableButAreNotFoundByADate(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, false);
            // old format, written literally: the sub-document
            findAndModify(morphium, Doc.of("name", "old"), Doc.of("$set", Doc.of("at", Doc.of("type", "instant", "seconds", T1.getEpochSecond(), "nanos", 0))), true);
            morphium.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(true);
            findAndModify(morphium, Doc.of("name", "new"), Doc.of("$set", Doc.of("at", T1)), true);   // date

            // the old document reads
            assertEquals(T1, morphium.createQueryFor(TimeDoc.class).f("name").eq("old").get().at);
            // a query with a date finds the date only: it is the same for the mapper's query and for a raw filter, which is the point
            assertEquals(List.of("new"), names(rawFind(morphium, Doc.of("at", T1))));
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("at").eq(T1).countAll());
        }
    }

    // ---- 8. lists, other raw commands, rawQuery ----------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void instantsInARawListAreBareDates(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$push", Doc.of("history", T1)), true);
            findAndModify(morphium, Doc.of("name", "a"), Doc.of("$push", Doc.of("history", T2)), false);
            // bare dates: no {"value": ...} wrapper, which store() writes for the elements of a list field
            assertEquals(List.of(Date.from(T1), Date.from(T2)), rawFind(morphium, Doc.of("name", "a")).get(0).get("history"));
            // a raw filter on the list matches an element, as for any date
            assertEquals(1, rawCount(morphium, Doc.of("history", Doc.of("$gt", T1))));
            assertEquals(0, rawCount(morphium, Doc.of("history", Doc.of("$gt", T2))));
            // and the mapper reads such a list
            assertEquals(List.of(T1, T2), new ArrayList<>(morphium.createQueryFor(TimeDoc.class).f("name").eq("a").get().history));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void insertUpdateAndAggregateTakeTheSameRule(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            InsertMongoCommand ins = new InsertMongoCommand(morphium.getDriver().getPrimaryConnection(null)).setDb(morphium.getDatabase()).setColl(coll(morphium)).setDocuments(List.of(Doc.of("name", "a", "at", T1), Doc.of("name", "b", "at", T3)));

            try {
                ins.execute();
            } finally {
                ins.releaseConnection();
            }

            assertEquals(Date.from(T1), rawFind(morphium, Doc.of("name", "a")).get(0).get("at"));

            UpdateMongoCommand up = new UpdateMongoCommand(morphium.getDriver().getPrimaryConnection(null)).setDb(morphium.getDatabase()).setColl(coll(morphium)).addUpdate(Doc.of("q", Doc.of("at", Doc.of("$lt", T2)), "u", Doc.of("$set", Doc.of("hi", T2)), "multi", true));

            try {
                up.execute();
            } finally {
                up.releaseConnection();
            }

            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("hi").eq(T2).countAll());

            DeleteMongoCommand del = new DeleteMongoCommand(morphium.getDriver().getPrimaryConnection(null)).setDb(morphium.getDatabase()).setColl(coll(morphium)).addDelete(Doc.of("q", Doc.of("at", Doc.of("$lte", T1)), "limit", 0));

            try {
                del.execute();
            } finally {
                del.releaseConnection();
            }

            // the document with at = T1 is deleted by a filter with an Instant, the one with T3 stays
            assertEquals(List.of("b"), names(rawFind(morphium, Doc.of())));

            AggregateMongoCommand agg = new AggregateMongoCommand(morphium.getDriver().getPrimaryConnection(null)).setDb(morphium.getDatabase()).setColl(coll(morphium)).setPipeline(List.of(Doc.of("$match", Doc.of("at", Doc.of("$gt", T2)))));

            try {
                assertEquals(1, agg.execute().size());
            } finally {
                agg.releaseConnection();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aRawAggregateDoesNotSwitchTheRuleOff(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            stored(morphium, "a", T1);

            // the InMemoryDriver runs a raw aggregate through a Morphium of its own on the same driver; setting that one up must not take the setting from the driver
            AggregateMongoCommand agg = new AggregateMongoCommand(morphium.getDriver().getPrimaryConnection(null)).setDb(morphium.getDatabase()).setColl(coll(morphium)).setPipeline(List.of(Doc.of("$match", Doc.of("at", Doc.of("$lt", T2)))));

            try {
                assertEquals(1, agg.execute().size());
            } finally {
                agg.releaseConnection();
            }

            findAndModify(morphium, Doc.of("name", "b"), Doc.of("$set", Doc.of("at", T3)), true);
            assertEquals(Date.from(T3), rawFind(morphium, Doc.of("name", "b")).get(0).get("at"));
            assertEquals(1, rawCount(morphium, Doc.of("at", Doc.of("$gt", T2))));
            assertEquals(1, morphium.createQueryFor(TimeDoc.class).f("at").gt(T2).countAll());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rawQueryOfTheMapperFollowsTheRuleToo(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            stored(morphium, "a", T1);
            stored(morphium, "b", T3);
            assertEquals(List.of("b"), morphium.createQueryFor(TimeDoc.class).rawQuery(Doc.of("at", Doc.of("$gt", T2))).asList().stream().map(d -> d.name).toList());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theCallersMapIsNotChanged(Morphium morphium) throws Exception {
        try (morphium) {
            prepare(morphium, true);
            Map<String, Object> filter = Doc.of("name", "a");
            Map<String, Object> set = Doc.of("at", T1);
            Map<String, Object> update = Doc.of("$set", set);
            findAndModify(morphium, filter, update, true);
            assertEquals(T1, set.get("at"), "the map of the caller must still hold the Instant");
            assertEquals(Doc.of("$set", Doc.of("at", T1)), update);
        }
    }
}
