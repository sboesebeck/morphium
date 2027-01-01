package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.EnumType;
import de.caluga.morphium.annotations.Enumerated;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.objectmapping.MorphiumTypeMapper;
import de.caluga.morphium.query.ReturnDocument;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-238: a literal that the field can never equal is refused, in conditions and in the values that a statement writes. On the InMemoryDriver and, with
 * {@code MORPHIUM_TEST_MONGO=host:port}, on MongoDB.
 */
class JdqlLiteralRefusalTest {

    enum Kind {
        A, B;

        @Override
        public String toString() {
            return "kind-" + name().toLowerCase();
        }
    }

    @Embedded
    static class Sub {
        char code;
        Date when;
    }

    @Entity
    static class Item {
        @Id
        String id;
        String text;
        int number;
        Long big;
        BigInteger bigInteger;
        BigDecimal decimal;
        AtomicInteger counter;
        Timestamp stamp;
        Date date;
        Calendar calendar;
        Instant instant;
        LocalDateTime dateTime;
        LocalDate day;
        LocalTime time;
        UUID uuid;
        MorphiumId ref;
        List<MorphiumId> refs;
        ObjectId oid;
        boolean flag;
        AtomicBoolean atomicFlag;
        char letter;
        Character boxedLetter;
        List<Character> letters;
        Sub sub;
        Kind kind;
        List<Kind> kinds;
        @Enumerated(EnumType.ORDINAL)
        Kind ordinal;
        Map<String, Date> dates;
    }

    static class Repo extends AbstractMorphiumRepository<Item, String> {
        Repo(Morphium morphium) {
            super(new RepositoryMetadata(Item.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    public record ByText(String text, long count) {
    }

    private static final MorphiumId REF = new MorphiumId();

    private Morphium morphium;
    private Repo repo;

    static Stream<String> drivers() {
        return System.getenv("MORPHIUM_TEST_MONGO") == null ? Stream.of("inmem") : Stream.of("inmem", "mongo");
    }

    private void start(String driver) {
        start(driver, true);
    }

    private void start(String driver, boolean bsonDates) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("last_jak_tests_" + System.nanoTime());
        cfg.objectMappingSettings().setUseBsonDateForJavaTime(bsonDates);

        if (driver.equals("mongo")) {
            String[] hp = System.getenv("MORPHIUM_TEST_MONGO").split(":");
            cfg.clusterSettings().addHostToSeed(hp[0], Integer.parseInt(hp[1]));
            cfg.driverSettings().setDriverName("PooledDriver");
        } else {
            cfg.clusterSettings().addHostToSeed("localhost");
            cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        }

        morphium = new Morphium(cfg);
        repo = new Repo(morphium);
    }

    private void storeOne() {
        Item item = new Item();
        item.id = "a";
        item.text = "t";
        item.number = 7;
        item.big = 7L;
        item.bigInteger = BigInteger.TEN;
        item.decimal = new BigDecimal("2.5");
        item.counter = new AtomicInteger(7);
        item.stamp = new Timestamp(1000);
        item.date = new Date(1000);
        item.day = LocalDate.ofEpochDay(18500);
        item.ref = REF;
        item.refs = List.of(REF);
        item.letter = 'A';
        item.boxedLetter = 'A';
        item.letters = List.of('A');
        item.sub = new Sub();
        item.sub.code = 'A';
        item.kind = Kind.B;
        item.kinds = List.of(Kind.B);
        item.ordinal = Kind.B;
        morphium.store(item);
    }

    @AfterEach
    void stop() {
        if (morphium != null) {
            if (!morphium.getDriver().getName().equals(InMemoryDriver.driverName)) {
                try {
                    var cmd = new de.caluga.morphium.driver.commands.DropDatabaseMongoCommand(morphium.getDriver().getPrimaryConnection(null));
                    cmd.setDb(morphium.getDatabase());

                    try {
                        cmd.execute();
                    } finally {
                        cmd.releaseConnection();
                    }
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }

            morphium.close();
        }
    }

    private Object run(String jdql, Class<?> record) {
        return JdqlMethodBridge.executeJdql(repo, jdql, "", -1, -1, -1, -1, new Object[0], false, false, false, false, false, "", false, record == null ? null : record.getName());
    }

    private int found(String where) {
        return ((List<?>) run("WHERE " + where, null)).size();
    }

    private long update(String set) {
        return JdqlMethodBridge.executeJdqlUpdate(repo, "UPDATE Item SET " + set + " WHERE id = 'a'", "", new Object[0]);
    }

    private Item read() {
        return morphium.createQueryFor(Item.class).f("id").eq("a").get();
    }

    private void refused(String where, String field, String type, String kind) {
        assertThatThrownBy(() -> found(where)).as(where).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Item." + field + " is a " + type)
            .hasMessageContaining("a " + kind + " literal").hasMessageNotContaining("secret").hasMessageNotContaining("987654");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aLiteralThatCanNeverMatchIsRefused(String driver) {
        start(driver);

        refused("text = 987654", "text", "String", "number");
        refused("number = 'secret'", "number", "int", "string");
        refused("big <> 'secret'", "big", "Long", "string");
        refused("bigInteger > 'secret'", "bigInteger", "BigInteger", "string");
        refused("decimal = \"secret\"", "decimal", "BigDecimal", "string");
        refused("counter = 'secret'", "counter", "AtomicInteger", "string");
        refused("number = some.secret.Name", "number", "int", "string");
        refused("stamp = 'secret'", "stamp", "Timestamp", "string");
        refused("date = 'secret'", "date", "Date", "string");
        refused("date < 987654", "date", "Date", "number");
        refused("calendar = 987654", "calendar", "Calendar", "number");
        refused("instant = 'secret'", "instant", "Instant", "string");
        refused("dateTime >= 987654", "dateTime", "LocalDateTime", "number");
        refused("day = 'secret'", "day", "LocalDate", "string");
        refused("time = 'secret'", "time", "LocalTime", "string");
        refused("uuid = 'secret'", "uuid", "UUID", "string");
        refused("uuid = 987654", "uuid", "UUID", "number");
        refused("ref = 'secret'", "ref", "MorphiumId", "string");
        refused("ref = 987654", "ref", "MorphiumId", "number");
        refused("refs = '" + REF + "'", "refs", "MorphiumId", "string");
        refused("oid = '" + REF + "'", "oid", "ObjectId", "string");
        refused("oid = 987654", "oid", "ObjectId", "number");
        refused("flag = 'secret'", "flag", "boolean", "string");
        refused("flag = 987654", "flag", "boolean", "number");
        refused("atomicFlag = 'secret'", "atomicFlag", "AtomicBoolean", "string");
        refused("letter = 'secret'", "letter", "char", "string");
        refused("boxedLetter = 'secret'", "boxedLetter", "Character", "string");
        refused("letters = 'secret'", "letters", "Character", "string");
        refused("sub.code = 'secret'", "sub.code", "char", "string");
        refused("sub.when = 'secret'", "sub.when", "Date", "string");
        refused("dates.k = 'secret'", "dates.k", "Date", "string");
        refused("kind = 'secret'", "kind", "Kind", "string");
        refused("kind <> 'secret'", "kind", "Kind", "string");
        refused("kind IN ('secret')", "kind", "Kind", "string");
        refused("kind NOT IN ('secret')", "kind", "Kind", "string");
        refused("kind = com.example.secret", "kind", "Kind", "string");
        refused("kinds = 'secret'", "kinds", "Kind", "string");
        refused("kind = 987654", "kind", "Kind", "number");
        refused("ordinal = 'secret'", "ordinal", "Kind", "string");
        refused("ordinal > 'secret'", "ordinal", "Kind", "string");

        // one bad member, a bad bound, a negated group
        refused("number IN (1, 'secret')", "number", "int", "string");
        refused("number BETWEEN 1 AND 'secret'", "number", "int", "string");
        refused("number NOT BETWEEN 'secret' AND 2", "number", "int", "string");
        refused("NOT (number = 'secret' OR text = 'x')", "number", "int", "string");
        refused("text = 'x' AND number = 'secret'", "number", "int", "string");

        // LIKE matches strings only
        for (String where : new String[] {"number LIKE 'secret%'", "letter LIKE 'A'", "date LIKE 'secret'", "ordinal LIKE 'B'", "ref LIKE 'secret'", "flag LIKE 'secret'"}) {
            assertThatThrownBy(() -> found(where)).as(where).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Item." + where.split(" ")[0]);
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void whatCanMatchStillDoes(String driver) {
        start(driver);
        storeOne();

        for (String where : new String[] {"text = 't'", "number = 7", "big = 7", "bigInteger = 10", "decimal = 2.5", "counter = 7", "stamp = 1000", "ref = '" + REF + "'",
                "ref IN ('" + REF + "')", "letter = 'A'", "letter = 65", "boxedLetter = 'A'", "letters = 'A'", "sub.code = 'A'", "sub.code IN ('A')", "kind = 'B'", "kind = B",
                "kind = com.example.B", "kinds = 'B'", "kind > 'A'", "kind BETWEEN 'AA' AND 'Z'", "ordinal = 'B'", "ordinal = 1", "text LIKE 't'", "kind LIKE 'B'", "kind LIKE B",
                "flag = FALSE"}) {
            assertThat(found(where)).as(where).isEqualTo(1);
        }

        assertThat(found("text = TRUE")).isZero();
        assertThat(found("text LIKE TRUE")).isZero();
        assertThat(found("date = TRUE")).isZero();
        assertThat(found("number = TRUE")).isZero();
        assertThat(found("date IS NOT NULL")).isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aNumberForADayAsAsLongAsItIsStoredAsOne(String driver) {
        start(driver, false);
        storeOne();

        assertThat(found("day = 18500")).isEqualTo(1);
        refused("day = '2020'", "day", "LocalDate", "string");
        refused("date = 987654", "date", "Date", "number");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aStatementWithABadLiteralChangesNothing(String driver) {
        start(driver);
        storeOne();

        assertThatThrownBy(() -> JdqlMethodBridge.executeJdqlDelete(repo, "DELETE FROM Item WHERE text = 't' OR number = 'x'", "", new Object[0]))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JdqlMethodBridge.executeJdqlUpdate(repo, "UPDATE Item SET text = 'z' WHERE number <> 'x'", "", new Object[0]))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(read().text).isEqualTo("t");

        for (String set : new String[] {"date = '2020'", "date = 5", "text = 5", "number = 'x'", "ref = 'x'", "uuid = 'x'", "flag = 'true'", "letter = 'ab'", "kind = 'nope'",
                "kind = 1", "ordinal = 'nope'", "sub.when = '2020'", "dates.k = 5", "date = date + 1", "uuid = uuid * 2"}) {
            assertThatThrownBy(() -> update("big = 9, " + set)).as(set).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Item." + set.split(" ")[0]).hasMessageContaining("cannot be written");
        }

        assertThat(read().big).isEqualTo(7L);
        assertThat(read().date).isEqualTo(new Date(1000));

        String spec = new AtomicUpdateSpec("id = 'a'", List.of("date='2020'"), List.of(), List.of(), false, false, ReturnDocument.AFTER, "", "").encode();
        assertThatThrownBy(() -> JdqlMethodBridge.executeAtomicCount(repo, spec, new Object[0])).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Item.date");
        String insert = new AtomicUpdateSpec("id = 'new'", List.of(), List.of("number='x'"), List.of(), true, false, ReturnDocument.AFTER, "", "").encode();
        assertThatThrownBy(() -> JdqlMethodBridge.executeAtomicCount(repo, insert, new Object[0])).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Item.number");
        String inc = new AtomicUpdateSpec("id = 'a'", List.of(), List.of(), List.of("text=1"), false, false, ReturnDocument.AFTER, "", "").encode();
        assertThatThrownBy(() -> JdqlMethodBridge.executeAtomicCount(repo, inc, new Object[0])).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Item.text");
        assertThat(morphium.createQueryFor(Item.class).countAll()).isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aValueThatFitsIsWrittenAsTheFieldStoresIt(String driver) {
        start(driver);
        storeOne();
        MorphiumId other = new MorphiumId();

        update("ref = '" + other + "', letter = 'b', sub.code = 'c', kind = 'A', ordinal = 'A', number = 8, stamp = 2000, text = 'w'");
        Item item = read();
        assertThat(item.ref).isEqualTo(other);
        assertThat(item.letter).isEqualTo('b');
        assertThat(item.sub.code).isEqualTo('c');
        assertThat(item.kind).isEqualTo(Kind.A);
        assertThat(item.ordinal).isEqualTo(Kind.A);
        assertThat(item.stamp.getTime()).isEqualTo(2000);
        assertThat(found("ref = '" + other + "' AND letter = 'b' AND sub.code = 'c' AND kind = 'A' AND ordinal = 'A'")).isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void havingChecksTheTypeOfTheAggregate(String driver) {
        start(driver);
        storeOne();
        String select = "SELECT text, COUNT(this), MIN(date), MAX(kind), SUM(number) GROUP BY text HAVING ";

        for (String having : new String[] {"COUNT(this) > 'secret'", "SUM(number) = 'secret'", "MIN(date) > 987654", "MIN(date) > 'secret'", "MAX(kind) = 'secret'"}) {
            assertThatThrownBy(() -> run(select + having, ByText.class)).as(having).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("literal")
                .hasMessageNotContaining("secret").hasMessageNotContaining("987654");
        }

        assertThat((List<?>) run("SELECT text, COUNT(this) GROUP BY text HAVING COUNT(this) > 0", ByText.class)).hasSize(1);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void anOwnMapperSkipsTheCheck(String driver) {
        start(driver);
        morphium.getMapper().registerCustomMapperFor(Date.class, new MorphiumTypeMapper<Date>() {
            @Override
            public Object marshall(Date o) {
                return o.getTime();
            }

            @Override
            public Date unmarshall(Object d) {
                return new Date(((Number) d).longValue());
            }
        });
        storeOne();

        assertThat(found("date = 1000")).isEqualTo(1);
        assertThat(found("date = 'x'")).isZero();
    }
}
