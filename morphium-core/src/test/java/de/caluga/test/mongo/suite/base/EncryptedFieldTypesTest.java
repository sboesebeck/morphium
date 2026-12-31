package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MongoType;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.BinaryData;
import de.caluga.morphium.encryption.AESEncryptionProvider;
import de.caluga.morphium.encryption.EncryptionKeyProvider;
import de.caluga.morphium.objectmapping.EncryptedValues;
import de.caluga.morphium.objectmapping.MorphiumTypeMapper;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** GH-593: what can be in an {@code @Encrypted} field, the keys, data of 6.3.13, and the repair of values that were written in plain text. */
@Tag("core")
public class EncryptedFieldTypesTest extends MultiDriverTestBase {

    private static final byte[] KEY = "1234567890abcdef".getBytes();
    private static final MorphiumId ID = new MorphiumId("507f1f77bcf86cd799439011");
    private static final UUID SOME_UUID = UUID.fromString("12345678-1234-1234-1234-123456789012");

    public enum Color {
        RED, GREEN
    }

    @Embedded
    public static class Sub {
        public String name;
        public Integer n;

        public Sub() {
        }

        Sub(String name, Integer n) {
            this.name = name;
            this.n = n;
        }
    }

    @Embedded
    public static class Typed {
        public MorphiumId ref;
        public Date when;
        public UUID uuid;
        public Character letter;
        public Color color;
        public List<MorphiumId> refs;
    }

    @Entity(collectionName = "enctypes")
    @NoCache
    public static class Types {
        @Id
        public String id;
        @Encrypted(keyName = "k")
        public String string;
        @Encrypted(keyName = "k")
        public Integer integer;
        @Encrypted(keyName = "k")
        public long longValue;
        @Encrypted(keyName = "k")
        public Double doubleValue;
        @Encrypted(keyName = "k")
        public Boolean bool;
        @Encrypted(keyName = "k")
        public Short shortValue;
        @Encrypted(keyName = "k")
        public char letter;
        @Encrypted(keyName = "k")
        public Character boxed;
        @Encrypted(keyName = "k")
        public BigDecimal decimal;
        @Encrypted(keyName = "k")
        public MorphiumId morphiumId;
        @Encrypted(keyName = "k")
        public ObjectId objectId;
        @Encrypted(keyName = "k")
        public Color color;
        @Encrypted(keyName = "k")
        public UUID uuid;
        @Encrypted(keyName = "k")
        public Date date;
        @Encrypted(keyName = "k")
        public Instant instant;
        @Encrypted(keyName = "k")
        public LocalDate localDate;
        @Encrypted(keyName = "k")
        public LocalDateTime localDateTime;
        @Encrypted(keyName = "k")
        public LocalTime localTime;
        @Encrypted(keyName = "k")
        public byte[] bytes;
        @Encrypted(keyName = "k")
        public int[] ints;
        @Encrypted(keyName = "k")
        public Sub sub;
        @Encrypted(keyName = "k")
        public Typed typed;
        @Encrypted(keyName = "k")
        public List<String> strings;
        @Encrypted(keyName = "k")
        public List<Integer> integers;
        @Encrypted(keyName = "k")
        public List<MorphiumId> ids;
        @Encrypted(keyName = "k")
        public List<Date> dates;
        @Encrypted(keyName = "k")
        public List<Sub> subs;
        @Encrypted(keyName = "k")
        public List<Color> colors;
        @Encrypted(keyName = "k")
        public Set<String> set;
        @Encrypted(keyName = "k")
        public Map<String, String> map;
        @Encrypted(keyName = "k")
        public Map<String, MorphiumId> idMap;
        @Encrypted(keyName = "k")
        public Object object;
    }

    @Entity(collectionName = "encdefaultkey")
    @NoCache
    public static class DefaultKey {
        @Id
        public String id;
        @Encrypted
        public String secret;
    }

    @Entity(collectionName = "encrepair")
    @NoCache
    public static class Repair {
        @Id
        public MorphiumId id;
        @Encrypted(keyName = "k")
        public String secret;
        @Encrypted(keyName = "k")
        public Integer number;
        public Holder holder;
    }

    @Embedded
    public static class Holder {
        @Encrypted(keyName = "k")
        public String secret;
        public String open;
    }

    @Embedded
    public static class ShortsInside {
        @Encrypted(keyName = "k")
        public short primitive;
        @Encrypted(keyName = "k")
        public Short wrapper;
    }

    @Entity(collectionName = "encshorts")
    @NoCache
    public static class Shorts {
        @Id
        public String id;
        @Encrypted(keyName = "k")
        public short primitive;
        @Encrypted(keyName = "k")
        public Short wrapper;
        public ShortsInside inside;
    }

    private static void keys(Morphium m) {
        m.getEncryptionKeyProvider().setEncryptionKey("k", KEY);
        m.getEncryptionKeyProvider().setDecryptionKey("k", KEY);
    }

    private static <T> T read(Morphium m, Class<T> cls) {
        return m.createQueryFor(cls).f("_id").eq("1").get();
    }

    private static Types allTypes() {
        Types t = new Types();
        t.id = "1";
        t.string = "[1,2]";
        t.integer = 5;
        t.longValue = 5000000000L;
        t.doubleValue = 1.5;
        t.bool = true;
        t.shortValue = 7;
        t.letter = '5';
        t.boxed = 'y';
        t.decimal = new BigDecimal("12.5");
        t.morphiumId = ID;
        t.objectId = new ObjectId(ID.toString());
        t.color = Color.GREEN;
        t.uuid = SOME_UUID;
        t.date = new Date(1700000000123L);
        t.instant = Instant.ofEpochSecond(1700000000, 123000000);
        t.localDate = LocalDate.of(2024, 3, 5);
        t.localDateTime = LocalDateTime.of(2024, 3, 5, 1, 2, 3, 4000000);
        t.localTime = LocalTime.of(1, 2, 3, 4000000);
        t.bytes = new byte[] {1, 2, 3};
        t.ints = new int[] {4, 5};
        t.sub = new Sub("a\"b", 3);
        t.typed = new Typed();
        t.typed.ref = ID;
        t.typed.when = new Date(1700000000123L);
        t.typed.uuid = SOME_UUID;
        t.typed.letter = 'x';
        t.typed.color = Color.RED;
        t.typed.refs = List.of(ID);
        t.strings = List.of("x", "Tue Nov 14 23:13:20 CET 2023", "{\"$date\":1}");
        t.integers = List.of(1, 2);
        t.ids = List.of(ID);
        t.dates = List.of(new Date(1700000000123L));
        t.subs = List.of(new Sub("s", 1));
        t.colors = List.of(Color.GREEN);
        t.set = Set.of("a", "b");
        t.map = Map.of("a", "b");
        t.idMap = Map.of("a", ID);
        t.object = "text";
        return t;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyTypeIsReadBackAsWritten(Morphium m) throws Exception {
        try (m) {
            keys(m);
            boolean before = m.getConfig().objectMappingSettings().isUseBsonDateForJavaTime();

            try {
                for (boolean bsonDate : new boolean[] {false, true}) {
                    m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(bsonDate);
                    m.clearCollection(Types.class);
                    m.store(allTypes());
                    Thread.sleep(100);
                    Types read = read(m, Types.class);
                    Types expected = allTypes();

                    for (java.lang.reflect.Field f : Types.class.getFields()) {
                        assertThat(f.get(read)).as(f.getName() + ", BSON date " + bsonDate).usingRecursiveComparison().isEqualTo(f.get(expected));
                    }
                }
            } finally {
                m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(before);
            }
        }
    }

    /** GH-651: stored as the bare number, as 6.3.18 did, and read into short and Short */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void shortIsStoredAsTheNumberAndReadBack(Morphium m) throws Exception {
        try (m) {
            keys(m);
            m.clearCollection(Shorts.class);
            Shorts s = new Shorts();
            s.id = "1";
            s.primitive = 5;
            s.wrapper = -6;
            s.inside = new ShortsInside();
            s.inside.primitive = 7;
            s.inside.wrapper = 8;
            m.store(s);
            Thread.sleep(100);

            Map<String, Object> raw = m.createQueryFor(Shorts.class).asMapList().get(0);
            assertThat(decrypted(raw.get("primitive"))).isEqualTo("5");
            assertThat(decrypted(raw.get("wrapper"))).isEqualTo("-6");
            assertThat(decrypted(((Map<?, ?>) raw.get("inside")).get("primitive"))).isEqualTo("7");
            assertThat(decrypted(((Map<?, ?>) raw.get("inside")).get("wrapper"))).isEqualTo("8");

            Shorts read = read(m, Shorts.class);
            assertThat(read.primitive).isEqualTo((short) 5);
            assertThat(read.wrapper).isEqualTo((short) -6);
            assertThat(read.inside.primitive).isEqualTo((short) 7);
            assertThat(read.inside.wrapper).isEqualTo((short) 8);
        }
    }

    /** GH-651: 7.0 snapshots wrote {"value": n}; that is read, too */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theWrappedShortOfSnapshotsIsRead(Morphium m) throws Exception {
        try (m) {
            keys(m);

            for (String form : List.of("{ \"value\" : 5 } ", "5")) {
                m.clearCollection(Shorts.class);
                m.storeMap("encshorts", new LinkedHashMap<>(Map.of("_id", "1", "primitive", encrypted(form), "wrapper", encrypted(form))));
                Thread.sleep(100);
                Shorts read = read(m, Shorts.class);
                assertThat(read.primitive).as(form).isEqualTo((short) 5);
                assertThat(read.wrapper).as(form).isEqualTo((short) 5);
            }

            for (String form : List.of("{ \"value\" : 70000 } ", "70000")) {
                for (String field : List.of("primitive", "wrapper")) {
                    m.clearCollection(Shorts.class);
                    m.storeMap("encshorts", new LinkedHashMap<>(Map.of("_id", "1", field, encrypted(form))));
                    Thread.sleep(100);
                    assertThatThrownBy(() -> read(m, Shorts.class)).as(field + " " + form).hasStackTraceContaining("The number is no short");
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void shortWithACustomMapperKeepsWorking(Morphium m) throws Exception {
        try (m) {
            keys(m);
            m.getMapper().registerCustomMapperFor(Short.class, new MorphiumTypeMapper<Short>() {
                @Override
                public Object marshall(Short o) {
                    return new LinkedHashMap<>(Map.of("text", "s" + o));
                }

                @Override
                public Short unmarshall(Object d) {
                    return Short.valueOf(((String) ((Map<?, ?>) d).get("text")).substring(1));
                }
            });
            m.clearCollection(Shorts.class);
            Shorts s = new Shorts();
            s.id = "1";
            s.primitive = 5;
            s.wrapper = 6;
            m.store(s);
            Thread.sleep(100);
            Shorts read = read(m, Shorts.class);
            assertThat(read.primitive).isEqualTo((short) 5);
            assertThat(read.wrapper).isEqualTo((short) 6);
        }
    }

    private static byte[] encrypted(String text) {
        AESEncryptionProvider p = new AESEncryptionProvider();
        p.setEncryptionKey(KEY);
        return p.encrypt(text.getBytes());
    }

    private static String decrypted(Object stored) {
        AESEncryptionProvider p = new AESEncryptionProvider();
        p.setDecryptionKey(KEY);
        return new String(p.decrypt(BinaryData.bytesOf(stored)));
    }

    /** field -> what 6.3.13 stored for it (AES, the key above), taken from a 6.3.13 instance */
    private static Map<String, String> written6313() {
        Map<String, String> ret = new LinkedHashMap<>();
        ret.put("string", "GcKEofOZIoVmog/duNvlyw==");                  // plain
        ret.put("integer", "15avhO0pOm5Ux7n/ibNvjQ==");                 // 5
        ret.put("longValue", "51qwM2pnEax3T+JG8QrKGQ==");               // 5000000000
        ret.put("doubleValue", "zUSIcXFdSVah9NH1/5tIpA==");
        ret.put("bool", "ZFXi7JaIPj0tKh7PYnNnFA==");
        ret.put("sub", "A0WSAlWQ7LBvYqQ0k54KFs1BiHELc1jvDeoGcEdJyDhl+g/PWXnSLbpTcPnd7X96");
        ret.put("strings", "TZMnn92dSdftGHgBOUmgvA==");                  // ["x","y"]
        ret.put("ids", "6XzhLlkdshbHR1kWoDXwurX8xFg4S2viSXSvHbznq8VWXXXcADTwCPaRSVYWoeFL");
        ret.put("map", "JbNn9lEDlDpw80pTKNqglsKjlIsgNICrGSFZvOH+2yU=");
        ret.put("morphiumId", "TBhEzZCpIlTN+VhOhHCLt9CaqmBz3NawMRbwIqSljQg=");
        ret.put("objectId", "TBhEzZCpIlTN+VhOhHCLt9CaqmBz3NawMRbwIqSljQg=");
        ret.put("color", "SEzKReEHGVpFtpoRTCf8Sg==");
        ret.put("uuid", "eWV/CMYfjYW8nuCHS/oFXbWrSgaXVCLJTwJKRdhKYXqLvFggejEoO9yZqeX+PegN");
        ret.put("date", "KgLwijJfD9U9/uhss9LDC8nsjOsGfSE9brCTF1tcq54=");    // Tue Nov 14 23:13:20 CET 2023
        ret.put("instant", "spxL4MH7q9rE5t1TRuNyNSmVCBOMo7Ct2c4sY5fBMcUpG13yaU6yZqtsJEqc/fBj466d4/4IG438xzS9dQtc+rD6+VHMKLihcvTwolVsrfWxhqae1x1EyM8Y2mwKcaM8NtClaiTv+lxp92aoblo6zw==");
        ret.put("localDate", "aC//tis3Mdmiqhflkh75m+Bv1nrJ1V0DX7gX5F0Dgk4=");
        ret.put("localDateTime", "QOMqy6yYpQwCGRy4uYMRQyYZwTnAQpYdGtoIgdY+muzFtBvLzUssW4RrbcgULjj27ja27ZIiIT9xh2LatOKCTe5+unmVX9o75PRJnOsfqvG54H5tDDusrEseDU6lv4yS");
        ret.put("localTime", "z4QRIbFqUIfJQVAvBW8182FWaXscXzC5R/pdVFIW8YA=");
        ret.put("decimal", "G8VWmMlrv6Zhs1lpY0NyS3LwwnF1FXaBD9QvqLIhUrc=");
        ret.put("bytes", "/LL19L5EZXsDoBG3jqDwbw==");
        ret.put("shortValue", "SHMsVMuUUJF4abyy2vhJKQ==");
        return ret;
    }

    private static Types read6313(Morphium m, Map<String, String> fields) throws Exception {
        m.clearCollection(Types.class);
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", "1");
        fields.forEach((k, v) -> doc.put(m.getARHelper().getMongoFieldName(Types.class, k), Base64.getDecoder().decode(v)));
        m.storeMap("enctypes", doc);
        Thread.sleep(100);
        return read(m, Types.class);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void dataOf6313IsReadable(Morphium m) throws Exception {
        try (m) {
            keys(m);
            Types t = read6313(m, written6313());
            assertThat(t.string).isEqualTo("plain");
            assertThat(t.integer).isEqualTo(5);
            assertThat(t.longValue).isEqualTo(5000000000L);
            assertThat(t.doubleValue).isEqualTo(1.5);
            assertThat(t.bool).isTrue();
            assertThat(t.sub.name).isEqualTo("a\"b");
            assertThat(t.sub.n).isEqualTo(3);
            assertThat(t.strings).containsExactly("x", "y");
            assertThat(t.ids).containsExactly(ID);
            assertThat(t.map).containsExactly(Map.entry("a", "b"));
            assertThat(t.morphiumId).isEqualTo(ID);
            assertThat(t.objectId).isEqualTo(new ObjectId(ID.toString()));
            assertThat(t.color).isEqualTo(Color.GREEN);
            assertThat(t.uuid).isEqualTo(SOME_UUID);
            // 6.x wrote Date.toString(): the milliseconds are gone
            assertThat(t.date.getTime()).isEqualTo(1700000000000L);
            assertThat(t.instant).isEqualTo(Instant.ofEpochSecond(1700000000, 123456789));
            assertThat(t.localDate).isEqualTo(LocalDate.of(2024, 3, 5));
            assertThat(t.localDateTime).isEqualTo(LocalDateTime.of(2024, 3, 5, 1, 2, 3, 4000000));
            assertThat(t.localTime).isEqualTo(LocalTime.of(1, 2, 3, 4000000));
            assertThat(t.decimal).isEqualByComparingTo("12.5");
            assertThat(t.bytes).containsExactly(1, 2, 3);
            assertThat(t.shortValue).isEqualTo((short) 7);

            // useBsonDateForJavaTime: 6.3.13 wrote {"value": Tue Mar 05 01:00:00 CET 2024}
            Types dates = read6313(m, Map.of("instant", "++fvzn81Y/IbNLlO9MjeQbtJB5GcCnm/AsAHLGXCZum7rK5eht29/5z6N9Rgx/a7",
                        "localDate", "++fvzn81Y/IbNLlO9MjeQSjZd9222tWcr2E4VFn3uZQBRvKF05rwARX2NBoDbXca"));
            assertThat(dates.instant).isEqualTo(Instant.ofEpochSecond(1700000000));
            assertThat(dates.localDate).isEqualTo(LocalDate.of(2024, 3, 5));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void withoutAKeyNameTheKeyOfDotIsUsed(Morphium m) throws Exception {
        try (m) {
            m.getEncryptionKeyProvider().setEncryptionKey(".", KEY);
            m.getEncryptionKeyProvider().setDecryptionKey(".", KEY);
            m.clearCollection(DefaultKey.class);
            DefaultKey d = new DefaultKey();
            d.id = "1";
            d.secret = "s";
            m.store(d);
            Thread.sleep(100);
            assertThat(read(m, DefaultKey.class).secret).isEqualTo("s");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aMissingKeyNamesTheKeyAndTheField(Morphium m) throws Exception {
        try (m) {
            m.clearCollection(Types.class);
            Types t = new Types();
            t.id = "1";
            t.string = "s";
            assertThatThrownBy(() -> m.store(t)).hasMessageContaining("encryption key 'k'").hasMessageContaining("'string'");
            m.storeMap("enctypes", new LinkedHashMap<>(Map.of("_id", "1", "string", new byte[16])));
            Thread.sleep(100);
            assertThatThrownBy(() -> read(m, Types.class)).hasMessageContaining("decryption key 'k'").hasMessageContaining("'string'");
        }
    }

    /** records the names that are asked for, throws for unknown ones */
    private static class Strict implements EncryptionKeyProvider {
        final Map<String, byte[]> keys = new LinkedHashMap<>();
        final List<String> asked = new ArrayList<>();

        @Override
        public void setEncryptionKey(String name, byte[] key) {
            keys.put(name, key);
        }

        @Override
        public void setDecryptionKey(String name, byte[] key) {
            keys.put(name, key);
        }

        @Override
        public byte[] getEncryptionKey(String name) {
            return getDecryptionKey(name);
        }

        @Override
        public byte[] getDecryptionKey(String name) {
            asked.add(name);

            if (!keys.containsKey(name)) {
                throw new IllegalStateException("unknown key " + name);
            }

            return keys.get(name);
        }
    }

    @Test
    public void theKeyOfTheClassNameComesFirstAndOnlyItsPresenceCounts() throws Exception {
        Encrypted enc = DefaultKey.class.getField("secret").getAnnotation(Encrypted.class);
        Strict provider = new Strict();
        provider.setDecryptionKey(".", KEY);
        assertThat(EncryptedValues.decryptionKey(provider, enc, DefaultKey.class, "secret")).isEqualTo(KEY);
        byte[] ofClass = "fedcba0987654321".getBytes();
        provider.setDecryptionKey(DefaultKey.class.getName(), ofClass);
        provider.asked.clear();
        assertThat(EncryptedValues.decryptionKey(provider, enc, DefaultKey.class, "secret")).isEqualTo(ofClass);
        assertThat(provider.asked).containsExactly(DefaultKey.class.getName());
        provider.keys.clear();
        assertThatThrownBy(() -> EncryptedValues.decryptionKey(provider, enc, DefaultKey.class, "secret"))
            .hasMessageContaining(DefaultKey.class.getName()).hasMessageContaining("or '.'").hasMessageContaining("'secret'");
    }

    /** the way of docs/security-guide.md, "Find values that were written in plain text" */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void valuesWrittenInPlainTextAreFoundAndEncrypted(Morphium m) throws Exception {
        try (m) {
            keys(m);
            m.clearCollection(Repair.class);
            Repair ok = new Repair();
            ok.secret = "fine";
            ok.number = 1;
            m.store(ok);
            MorphiumId broken = new MorphiumId();
            m.storeMap("encrepair", new LinkedHashMap<>(Map.of("_id", broken, "secret", "plain", "number", 42,
                        "holder", new LinkedHashMap<>(Map.of("secret", "nested", "open", "o")))));
            Thread.sleep(100);

            for (Map<String, Object> raw : m.createQueryFor(Repair.class).f("secret").type(MongoType.STRING).asMapList()) {
                Repair r = new Repair();
                r.id = new MorphiumId(raw.get("_id").toString());
                r.secret = (String) raw.get("secret");
                m.updateUsingFields(r, "secret");
            }

            for (Map<String, Object> raw : m.createQueryFor(Repair.class).f("number").type(MongoType.INTEGER).asMapList()) {
                Repair r = new Repair();
                r.id = new MorphiumId(raw.get("_id").toString());
                r.number = (Integer) raw.get("number");
                m.updateUsingFields(r, "number");
            }

            for (Map<String, Object> raw : m.createQueryFor(Repair.class).f("holder.secret").type(MongoType.STRING).asMapList()) {
                Map<?, ?> holder = (Map<?, ?>) raw.get("holder");
                Repair r = new Repair();
                r.id = new MorphiumId(raw.get("_id").toString());
                r.holder = new Holder();
                r.holder.secret = (String) holder.get("secret");
                r.holder.open = (String) holder.get("open");
                m.updateUsingFields(r, "holder");
            }

            Thread.sleep(100);
            assertThat(m.createQueryFor(Repair.class).f("secret").type(MongoType.STRING).countAll()).isZero();
            assertThat(m.createQueryFor(Repair.class).f("number").type(MongoType.INTEGER).countAll()).isZero();
            assertThat(m.createQueryFor(Repair.class).f("holder.secret").type(MongoType.STRING).countAll()).isZero();
            Repair read = m.createQueryFor(Repair.class).f("_id").eq(broken).get();
            assertThat(read.secret).isEqualTo("plain");
            assertThat(read.number).isEqualTo(42);
            assertThat(read.holder.secret).isEqualTo("nested");
            assertThat(read.holder.open).isEqualTo("o");
        }
    }
}
