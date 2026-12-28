package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/** #576: a BSON timestamp behaves on every server as on mongod 8/9, and a client reads it as {@link MongoTimestamp}. */
@Tag("core")
public class MongoTimestampParityTest extends MultiDriverTestBase {

    private static final String COLL = "mongo_timestamp_parity";
    private static final MongoTimestamp TS = new MongoTimestamp(1_700_000_000, 7);

    @Entity(collectionName = COLL)
    public static class Stamped {
        @Id
        public String id;
        public MongoTimestamp stamp;
        public long number;
        public Date date;
    }

    private static void drop(Morphium m) throws Exception {
        DropMongoCommand drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL);

        try {
            drop.execute();
        } finally {
            drop.releaseConnection();
        }
    }

    private static void insert(Morphium m, Map<String, Object> doc) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setDocuments(List.of(doc));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static List<Object> ids(Morphium m, Map<String, Object> filter, Map<String, Object> sort) throws Exception {
        return find(m, filter, sort).stream().map(d -> d.get("_id")).toList();
    }

    private static List<Map<String, Object>> find(Morphium m, Map<String, Object> filter, Map<String, Object> sort) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setFilter(filter).setSort(sort);

        try {
            return find.execute();
        } finally {
            find.releaseConnection();
        }
    }

    private static Object eval(Morphium m, Object expression) throws Exception {
        AggregateMongoCommand agg = new AggregateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL)
                .setPipeline(List.of(Doc.of("$match", Doc.of("_id", "ts")), Doc.of("$project", Doc.of("_id", 0, "r", expression))));

        try {
            return agg.execute().get(0).get("r");
        } finally {
            agg.releaseConnection();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aTimestampIsReadAsMongoTimestamp(Morphium m) throws Exception {
        try (m) {
            drop(m);
            MongoTimestamp big = new MongoTimestamp((int) 3_000_000_000L, (int) 3_500_000_000L);
            insert(m, Doc.of("_id", "ts", "v", TS, "big", big, "list", List.of(TS)));
            Map<String, Object> doc = find(m, Doc.of(), null).get(0);

            assertThat(doc.get("v")).isEqualTo(TS);
            assertThat(doc.get("big")).isEqualTo(big);
            assertThat((List<Object>) doc.get("list")).containsExactly(TS);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aTimestampSortsAndMatchesAsOnMongod(Morphium m) throws Exception {
        try (m) {
            drop(m);
            insert(m, Doc.of("_id", "regex", "v", Pattern.compile("^a")));
            insert(m, Doc.of("_id", "ts", "v", TS));
            insert(m, Doc.of("_id", "date", "v", new Date(2_000_000_000_000L)));
            insert(m, Doc.of("_id", "number", "v", Long.MAX_VALUE));

            assertThat(ids(m, Doc.of(), Doc.of("v", 1))).containsExactly("number", "date", "ts", "regex");
            assertThat(ids(m, Doc.of("v", Doc.of("$type", 17)), null)).containsExactly("ts");
            assertThat(ids(m, Doc.of("v", Doc.of("$type", "timestamp")), null)).containsExactly("ts");
            assertThat(ids(m, Doc.of("$jsonSchema", Doc.of("properties", Doc.of("v", Doc.of("bsonType", "timestamp")))), null)).containsExactly("ts");
            assertThat(ids(m, Doc.of("v", Doc.of("$type", "long")), null)).containsExactly("number");
            assertThat(ids(m, Doc.of("v", TS.getValue()), null)).isEmpty();
            assertThat(ids(m, Doc.of("v", TS), null)).containsExactly("ts");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theExpressionOperatorsReadTheSeconds(Morphium m) throws Exception {
        try (m) {
            drop(m);
            insert(m, Doc.of("_id", "ts", "v", TS));
            Date date = new Date(1_700_000_000_000L);

            assertThat(eval(m, Doc.of("$toDate", "$v"))).isEqualTo(date);
            assertThat(eval(m, Doc.of("$convert", Doc.of("input", "$v", "to", "date")))).isEqualTo(date);
            assertThat(eval(m, Doc.of("$type", "$v"))).isEqualTo("timestamp");
            assertThat(eval(m, Doc.of("$isNumber", "$v"))).isEqualTo(false);
            Map<String, Integer> parts = Map.of("$year", 2023, "$month", 11, "$dayOfMonth", 14, "$dayOfWeek", 3, "$dayOfYear", 318,
                    "$hour", 22, "$minute", 13, "$second", 20, "$millisecond", 0, "$week", 46);

            for (Map.Entry<String, Integer> part : parts.entrySet()) {
                assertThat(((Number) eval(m, Doc.of(part.getKey(), "$v"))).intValue()).as(part.getKey()).isEqualTo(part.getValue());
            }

            assertThat(eval(m, Doc.of("$dateToString", Doc.of("date", "$v", "format", "%Y-%m-%dT%H:%M:%S.%L")))).isEqualTo("2023-11-14T22:13:20.000");
            assertThat(eval(m, Doc.of("$dateAdd", Doc.of("startDate", "$v", "unit", "second", "amount", 1)))).isEqualTo(new Date(1_700_000_001_000L));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void entitiesReadAndStoreTimestamps(Morphium m) throws Exception {
        try (m) {
            drop(m);
            insert(m, Doc.of("_id", "ts", "stamp", TS, "number", TS, "date", TS));
            Stamped read = m.createQueryFor(Stamped.class).f("stamp").eq(TS).get();

            assertThat(read).isNotNull();
            assertThat(read.stamp).isEqualTo(TS);
            assertThat(read.number).isEqualTo(TS.getValue());
            assertThat(read.date).isEqualTo(new Date(1_700_000_000_000L));

            read.id = "copy";
            m.store(read);
            Map<String, Object> stored = find(m, Doc.of("_id", "copy"), null).get(0);
            assertThat(stored.get("stamp")).isEqualTo(TS);
            assertThat(stored.get("number")).isEqualTo(TS.getValue());
            assertThat(stored.get("date")).isEqualTo(new Date(1_700_000_000_000L));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aChangeStreamEventArrivesWithItsClusterTime(Morphium m) throws Exception {
        try (m) {
            drop(m);
            insert(m, Doc.of("_id", "first"));
            AtomicLong clusterTime = new AtomicLong();
            ChangeStreamMonitor monitor = new ChangeStreamMonitor(m, COLL, false);
            monitor.addListener(evt -> {
                clusterTime.set(evt.getClusterTime());
                return true;
            });
            monitor.start();

            try {
                long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);

                for (int i = 0; clusterTime.get() == 0 && System.currentTimeMillis() < deadline; i++) {
                    insert(m, Doc.of("_id", "event-" + i, "v", TS));
                    Thread.sleep(250);
                }
            } finally {
                monitor.terminate();
            }

            assertThat(clusterTime.get()).as("an event arrived").isPositive();

            // the InMemoryDriver in this JVM reports epoch millis there, every server a timestamp with the seconds in the upper half
            if (!(m.getDriver() instanceof InMemoryDriver)) {
                assertThat(clusterTime.get() >>> 32).isCloseTo(System.currentTimeMillis() / 1000, org.assertj.core.data.Offset.offset(3600L));
            }
        }
    }
}
