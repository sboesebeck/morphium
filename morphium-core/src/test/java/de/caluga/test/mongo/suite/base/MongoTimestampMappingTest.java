package de.caluga.test.mongo.suite.base;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.ObjectMapperImpl;
import de.caluga.morphium.Utils;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.changestream.ChangeStreamEvent;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonDecoder;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.wire.HelloResult;
import de.caluga.morphium.messaging.Msg;
import de.caluga.morphium.replicaset.ReplicaSetStatus;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/** #576: what a BSON timestamp that comes from the decoder turns into in the typed API. No database. */
@Tag("core")
public class MongoTimestampMappingTest {

    private static final MongoTimestamp TS = new MongoTimestamp(1_700_000_000, 7);
    private static final long RAW = TS.getValue();
    private static final long MILLIS = 1_700_000_000_000L;
    /** seconds 0, so the raw value fits into an int */
    private static final MongoTimestamp TINY = new MongoTimestamp(0, 5);

    private final ObjectMapperImpl mapper = new ObjectMapperImpl();

    @Entity
    public static class Holder {
        @Id
        public String id;
        public MongoTimestamp stamp;
        public long primitive;
        public Long boxed;
        public long[] array;
        public Long[] boxedArray;
        public List<Long> list;
        public Set<Long> set;
        public Map<String, Long> map;
        public List<Date> dates;
        public Date date;
        public Timestamp sqlTimestamp;
        public Instant instant;
        public LocalDateTime localDateTime;
        public AtomicLong atomicLong;
        public AtomicInteger atomicInt;
        public BigDecimal decimal;
        public BigInteger bigInteger;
        public Object object;
        public Map<String, Object> objectMap;
        public List<Object> objectList;
    }

    @Entity
    public static class LongId {
        @Id
        public long id;
    }

    @Entity
    public static class BoxedId {
        @Id
        public Long id;
    }

    @Embedded
    public record Rec(long primitive, Long boxed, Date date, MongoTimestamp stamp) {}

    /** the values as a driver hands them out */
    private static Map<String, Object> wire(Map<String, Object> doc) throws Exception {
        return BsonDecoder.decodeDocument(BsonEncoder.encodeDocument(doc));
    }

    private Holder read(String field, Object value) throws Exception {
        return mapper.deserialize(Holder.class, wire(Doc.of("_id", "a", field, value)));
    }

    @Test
    public void aTimestampFieldAndUntypedFieldsKeepTheType() throws Exception {
        assertThat(read("stamp", TS).stamp).isEqualTo(TS);
        assertThat(read("object", TS).object).isEqualTo(TS);
        assertThat(read("object_map", Doc.of("k", TS)).objectMap).containsEntry("k", TS);
        assertThat(read("object_list", List.of(TS)).objectList).containsExactly(TS);
    }

    @Test
    public void longTargetsHoldTheRawValue() throws Exception {
        assertThat(read("primitive", TS).primitive).isEqualTo(RAW);
        assertThat(read("boxed", TS).boxed).isEqualTo(RAW);
        assertThat(read("array", List.of(TS, TINY)).array).containsExactly(RAW, 5L);
        assertThat(read("boxed_array", List.of(TS)).boxedArray).containsExactly(RAW);
        assertThat(read("list", List.of(TS)).list).containsExactly(RAW);
        assertThat(read("set", List.of(TS)).set).containsExactly(RAW);
        assertThat(read("map", Doc.of("k", TS)).map).containsEntry("k", RAW);
    }

    @Test
    public void mappersThatReadALongReadTheRawValue() throws Exception {
        assertThat(read("atomic_long", TS).atomicLong.get()).isEqualTo(RAW);
        assertThat(read("atomic_int", TINY).atomicInt.get()).isEqualTo(5);
        assertThat(read("decimal", TS).decimal).isEqualByComparingTo(BigDecimal.valueOf(RAW));
        assertThat(read("big_integer", TS).bigInteger).isEqualTo(BigInteger.valueOf(RAW));
    }

    @Test
    public void timeTargetsHoldTheSecondsOfTheTimestamp() throws Exception {
        assertThat(read("date", TS).date).isEqualTo(new Date(MILLIS));
        assertThat(read("dates", List.of(TS)).dates).containsExactly(new Date(MILLIS));
        assertThat(read("sql_timestamp", TS).sqlTimestamp).isEqualTo(new Timestamp(MILLIS));
        assertThat(read("instant", TS).instant).isEqualTo(Instant.ofEpochMilli(MILLIS));
        assertThat(read("local_date_time", TS).localDateTime).isEqualTo(LocalDateTime.ofEpochSecond(1_700_000_000, 0, ZoneOffset.UTC));
        // seconds above 2^31 are unsigned
        assertThat(read("date", new MongoTimestamp((int) 3_000_000_000L, 1)).date).isEqualTo(new Date(3_000_000_000_000L));
    }

    @Test
    public void idsAndRecordsReadATimestamp() throws Exception {
        assertThat(mapper.deserialize(LongId.class, wire(Doc.of("_id", TS))).id).isEqualTo(RAW);
        assertThat(mapper.deserialize(BoxedId.class, wire(Doc.of("_id", TS))).id).isEqualTo(RAW);
        Rec rec = mapper.deserialize(Rec.class, wire(Doc.of("primitive", TS, "boxed", TS, "date", TS, "stamp", TS)));
        assertThat(rec).isEqualTo(new Rec(RAW, RAW, new Date(MILLIS), TS));
    }

    @Test
    public void aTimestampIsStoredAsItIs() throws Exception {
        Holder h = new Holder();
        h.id = "a";
        h.stamp = TS;
        h.object = TS;
        h.objectMap = Doc.of("k", TS, "nested", Doc.of("list", List.of(TS)));
        h.objectList = List.of(TS, Doc.of("k", TS));
        Map<String, Object> doc = wire(mapper.serialize(h));

        assertThat(doc.get("stamp")).isEqualTo(TS);
        assertThat(doc.get("object")).isEqualTo(TS);
        assertThat(((Map<?, ?>) doc.get("object_map")).get("k")).isEqualTo(TS);
        assertThat((List<Object>) doc.get("object_list")).first().isEqualTo(TS);
    }

    @Test
    public void aRawReplicaSetStatusFitsIntoAMessage() throws Exception {
        Msg msg = new Msg("name", "msg", "value");
        msg.setMapValue(Doc.of("replstat", Doc.of("members", List.of(Doc.of("optime", TS)), "times", new Object[] {TS})));
        Map<String, Object> back = wire(mapper.serialize(msg));
        Msg read = mapper.deserialize(Msg.class, back);
        Map<?, ?> replstat = (Map<?, ?>) read.getMapValue().get("replstat");

        assertThat(((Map<?, ?>) ((List<?>) replstat.get("members")).get(0)).get("optime")).isEqualTo(TS);
    }

    @Test
    public void theClusterTimeOfAChangeStreamEventIsTheRawValue() throws Exception {
        ChangeStreamEvent evt = mapper.deserialize(ChangeStreamEvent.class, wire(Doc.of("operationType", "insert", "clusterTime", TS)));

        assertThat(evt.getClusterTime()).isEqualTo(RAW);
    }

    @Test
    public void theReplicaSetStatusReadsItsRecoveryTimestamp() throws Exception {
        ReplicaSetStatus status = mapper.deserialize(ReplicaSetStatus.class, wire(Doc.of("lastStableRecoveryTimestamp", TS)));

        assertThat(status.getLastStableRecoveryTimestamp()).isEqualTo(RAW);
    }

    @Test
    public void helloReadsItsOperationTimeWithoutAnError() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(HelloResult.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try {
            HelloResult hello = HelloResult.fromMsg(wire(Doc.of("operationTime", TS, "ok", 1.0)));

            assertThat(hello.getOperationTime()).isEqualTo(RAW);
            assertThat(appender.list).noneMatch(e -> e.getLevel().isGreaterOrEqual(Level.ERROR));
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    public void jsonUsesTheExtendedForm() throws Exception {
        StringWriter out = new StringWriter();
        Utils.writeJson(new MongoTimestamp((int) 3_000_000_000L, (int) 3_500_000_000L), out);

        assertThat(out.toString()).isEqualTo("{\"$timestamp\":{\"t\":3000000000,\"i\":3500000000}}");
    }
}
