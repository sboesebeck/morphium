package de.caluga.test.compat;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.test.support.TestConfig;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Recorder of the version differential (MOR-135), data part: writes a fixed set of documents ({@code compat.mode=write}), reports per document the stored form,
 * the value that is read and whether {@code f(field).eq(value)} finds it ({@code compat.mode=read}), or drops its collections ({@code compat.mode=drop}), in
 * the database {@code compat.db} of a real MongoDB. It asserts nothing: {@code scripts/compat/version-differential.sh} copies this file unchanged into a
 * checkout of the previous release, lets both versions write, lets both read what the previous release wrote, and compares the files named by {@code compat.out}.
 * <p>
 * The file therefore uses only API that the previous release has too (no reflection): keep it that way, a call that the previous release lacks breaks the tool.
 * It is tagged {@code compat} and skipped without {@code compat.out}, so no regular suite runs it. One document per case: a type that one version cannot write
 * or read costs one line, not the run.
 * <p>
 * Not covered: {@code @Embedded} and {@code @Reference} fields, polymorphic entities, {@code @Version}, {@code @Enumerated} (the previous release does not have
 * it), encrypted fields, {@code Optional}, raw updates and raw inserts through the driver, the update builder, aggregation, and the InMemoryDriver.
 */
@Tag("compat")
class VersionDifferentialDataTest {

    enum Color { RED, GREEN }

    @Entity(collectionName = "compat_probe")
    public static class Probe {
        @Id
        public String id;
        public Instant instant;
        public LocalDateTime ldt;
        public LocalDate ld;
        public LocalTime lt;
        public Color en;
        public UUID uuid;
        public BigDecimal bd;
        public BigDecimal bdbig;
        public BigInteger bi;
        public byte[] bytes;
        public Character ch;
        public Short sh;
        public Byte by;
        public Float fl;
        public Date date;
        public List<Instant> instants;
        public List<Color> ens;
        public List<BigDecimal> bds;
        public List<UUID> uuids;
        public List<Short> shorts;
        public Map<String, Object> payload;
    }

    /** the primitive fields have their own entities: a primitive is written with every document of its class */
    @Entity(collectionName = "compat_short_prim")
    public static class ShortPrim {
        @Id
        public String id;
        public short v;
    }

    @Entity(collectionName = "compat_char_prim")
    public static class CharPrim {
        @Id
        public String id;
        public char v;
    }

    private interface Writer<T> {
        void write(Morphium m, Case<T> c) throws Exception;
    }

    /**
     * One document: the entity, how it is written, the field and the path that is asked for, the value it is asked with and how the typed value is read.
     * {@code value} builds a NEW object each time.
     */
    private record Case<T>(String id, Class<T> type, Supplier<T> blank, BiConsumer<T, String> setId, Writer<T> writer, BiConsumer<T, Object> fill, String field, String path,
                           Supplier<Object> value, Supplier<Object> match, Function<T, Object> read) {
    }

    private static final Instant I = Instant.ofEpochSecond(1600000000L, 123_000_000);
    private static final UUID U = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");

    private static <T> T blank(Case<T> c) {
        T o = c.blank().get();
        c.setId().accept(o, c.id());
        return o;
    }

    private static <T> void byStore(Morphium m, Case<T> c) {
        T o = blank(c);
        c.fill().accept(o, c.value().get());
        m.store(o);
    }

    private static <T> void bySet(Morphium m, Case<T> c) {
        m.store(blank(c));
        m.createQueryFor(c.type()).f("id").eq(c.id()).set(c.field(), c.value().get());
    }

    private static <T> void byFindOneAndUpdateSet(Morphium m, Case<T> c) {
        m.store(blank(c));
        Map<String, Object> set = new LinkedHashMap<>();
        set.put(c.field(), c.value().get());
        Map<String, Object> update = new LinkedHashMap<>();
        update.put("$set", set);
        m.createQueryFor(c.type()).f("id").eq(c.id()).findOneAndUpdate(update);
    }

    /** {@code $push} of the match value: the element arrives without the class name that store() would add to a list element */
    private static <T> void byFindOneAndUpdatePush(Morphium m, Case<T> c) {
        m.store(blank(c));
        Map<String, Object> push = new LinkedHashMap<>();
        push.put(c.field(), c.match().get());
        Map<String, Object> update = new LinkedHashMap<>();
        update.put("$push", push);
        m.createQueryFor(c.type()).f("id").eq(c.id()).findOneAndUpdate(update);
    }

    /** the same on a list that exists and is empty: the {@code $push} onto the null that store() writes for an unset list is refused by MongoDB */
    private static <T> void byFindOneAndUpdatePushToEmpty(Morphium m, Case<T> c) {
        T o = blank(c);
        c.fill().accept(o, new ArrayList<>());
        m.store(o);
        Map<String, Object> push = new LinkedHashMap<>();
        push.put(c.field(), c.match().get());
        Map<String, Object> update = new LinkedHashMap<>();
        update.put("$push", push);
        m.createQueryFor(c.type()).f("id").eq(c.id()).findOneAndUpdate(update);
    }

    private static Case<Probe> probe(String way, Writer<Probe> writer, String field, Supplier<Object> value, BiConsumer<Probe, Object> fill, Function<Probe, Object> read) {
        return new Case<>(way + "." + field, Probe.class, Probe::new, (p, id) -> p.id = id, writer, fill, field, field, value, value, read);
    }

    private static Case<Probe> element(String way, Writer<Probe> writer, String field, Supplier<Object> list, Supplier<Object> element, BiConsumer<Probe, Object> fill,
                                       Function<Probe, Object> read) {
        return new Case<>(way + "." + field + "[elem]", Probe.class, Probe::new, (p, id) -> p.id = id, writer, fill, field, field, list, element, read);
    }

    private static Case<Probe> payload(String key, Supplier<Object> value) {
        return new Case<>("store.payload." + key, Probe.class, Probe::new, (p, id) -> p.id = id, VersionDifferentialDataTest::byStore, (p, v) -> {
            p.payload = new LinkedHashMap<>();
            p.payload.put(key, v);
        }, "payload", "payload." + key, value, value, p -> p.payload == null ? null : p.payload.get(key));
    }

    @SuppressWarnings("unchecked")
    private static List<Case<?>> cases() {
        List<Case<?>> c = new ArrayList<>();
        Writer<Probe> store = VersionDifferentialDataTest::byStore;
        Writer<Probe> set = VersionDifferentialDataTest::bySet;
        Writer<Probe> fauSet = VersionDifferentialDataTest::byFindOneAndUpdateSet;
        Writer<Probe> fauPush = VersionDifferentialDataTest::byFindOneAndUpdatePush;
        Writer<Probe> fauPushToEmpty = VersionDifferentialDataTest::byFindOneAndUpdatePushToEmpty;

        c.add(probe("store", store, "instant", () -> I, (p, v) -> p.instant = (Instant) v, p -> p.instant));
        c.add(probe("store", store, "ldt", () -> LocalDateTime.of(2026, 8, 25, 21, 43, 24), (p, v) -> p.ldt = (LocalDateTime) v, p -> p.ldt));
        c.add(probe("store", store, "ld", () -> LocalDate.of(2026, 8, 25), (p, v) -> p.ld = (LocalDate) v, p -> p.ld));
        c.add(probe("store", store, "lt", () -> LocalTime.of(21, 43, 24), (p, v) -> p.lt = (LocalTime) v, p -> p.lt));
        c.add(probe("store", store, "en", () -> Color.RED, (p, v) -> p.en = (Color) v, p -> p.en));
        c.add(probe("store", store, "uuid", () -> U, (p, v) -> p.uuid = (UUID) v, p -> p.uuid));
        // 0.1 has no exact double, the big one does not fit a double at all
        c.add(probe("store", store, "bd", () -> new BigDecimal("0.1"), (p, v) -> p.bd = (BigDecimal) v, p -> p.bd));
        c.add(probe("store", store, "bdbig", () -> new BigDecimal("12345678901234567890.123456789"), (p, v) -> p.bdbig = (BigDecimal) v, p -> p.bdbig));
        c.add(probe("store", store, "bi", () -> new BigInteger("12345678901234567890"), (p, v) -> p.bi = (BigInteger) v, p -> p.bi));
        c.add(probe("store", store, "bytes", () -> new byte[] {1, 2, 3}, (p, v) -> p.bytes = (byte[]) v, p -> p.bytes));
        c.add(probe("store", store, "ch", () -> 'A', (p, v) -> p.ch = (Character) v, p -> p.ch));
        c.add(probe("store", store, "sh", () -> (short) 7, (p, v) -> p.sh = (Short) v, p -> p.sh));
        c.add(probe("store", store, "by", () -> (byte) 3, (p, v) -> p.by = (Byte) v, p -> p.by));
        c.add(probe("store", store, "fl", () -> 0.1f, (p, v) -> p.fl = (Float) v, p -> p.fl));
        c.add(probe("store", store, "date", () -> new Date(1600000000123L), (p, v) -> p.date = (Date) v, p -> p.date));

        c.add(new Case<>("store.short", ShortPrim.class, ShortPrim::new, (p, id) -> p.id = id, VersionDifferentialDataTest::byStore, (p, v) -> p.v = (Short) v, "v", "v",
                         () -> (short) 7, () -> (short) 7, p -> p.v));
        c.add(new Case<>("store.char", CharPrim.class, CharPrim::new, (p, id) -> p.id = id, VersionDifferentialDataTest::byStore, (p, v) -> p.v = (Character) v, "v", "v",
                         () -> 'A', () -> 'A', p -> p.v));

        c.add(element("store", store, "instants", () -> new ArrayList<>(List.of(I)), () -> I, (p, v) -> p.instants = (List<Instant>) v, p -> p.instants));
        c.add(element("store", store, "ens", () -> new ArrayList<>(List.of(Color.RED)), () -> Color.RED, (p, v) -> p.ens = (List<Color>) v, p -> p.ens));
        c.add(element("store", store, "bds", () -> new ArrayList<>(List.of(new BigDecimal("0.1"))), () -> new BigDecimal("0.1"), (p, v) -> p.bds = (List<BigDecimal>) v, p -> p.bds));
        c.add(element("store", store, "uuids", () -> new ArrayList<>(List.of(U)), () -> U, (p, v) -> p.uuids = (List<UUID>) v, p -> p.uuids));
        c.add(element("store", store, "shorts", () -> new ArrayList<>(List.of((short) 7)), () -> (short) 7, (p, v) -> p.shorts = (List<Short>) v, p -> p.shorts));

        c.add(payload("when", () -> I));
        c.add(payload("e", () -> Color.RED));
        c.add(payload("bd", () -> new BigDecimal("0.1")));
        c.add(payload("u", () -> U));
        c.add(payload("sh", () -> (short) 7));

        c.add(probe("set", set, "instant", () -> I, (p, v) -> p.instant = (Instant) v, p -> p.instant));
        c.add(probe("set", set, "bd", () -> new BigDecimal("0.1"), (p, v) -> p.bd = (BigDecimal) v, p -> p.bd));
        c.add(probe("set", set, "sh", () -> (short) 7, (p, v) -> p.sh = (Short) v, p -> p.sh));

        c.add(probe("findOneAndUpdate", fauSet, "bd", () -> new BigDecimal("0.1"), (p, v) -> p.bd = (BigDecimal) v, p -> p.bd));
        c.add(probe("findOneAndUpdate", fauSet, "instant", () -> I, (p, v) -> p.instant = (Instant) v, p -> p.instant));
        c.add(element("findOneAndUpdate.push", fauPush, "instants", () -> new ArrayList<>(List.of(I)), () -> I, (p, v) -> p.instants = (List<Instant>) v, p -> p.instants));
        c.add(element("findOneAndUpdate.pushToEmpty", fauPushToEmpty, "instants", () -> new ArrayList<>(List.of(I)), () -> I, (p, v) -> p.instants = (List<Instant>) v, p -> p.instants));
        return c;
    }

    private static String hex(byte[] b) {
        StringBuilder s = new StringBuilder();

        for (byte x : b) {
            s.append(String.format("%02x", x));
        }

        return s.toString();
    }

    /** a value with its runtime class, also inside lists and maps; nothing that depends on the time zone, the locale or the identity of an object */
    private static String describe(Object o) {
        if (o == null) {
            return "null";
        }

        if (o instanceof byte[] b) {
            return "byte[]:" + hex(b);
        }

        if (o instanceof Calendar cal) {
            return "Calendar:ms=" + cal.getTimeInMillis();
        }

        if (o instanceof Date d) {
            return o.getClass().getSimpleName() + ":ms=" + d.getTime();
        }

        if (o instanceof Map<?, ?> map) {
            TreeMap<String, String> sorted = new TreeMap<>();

            for (Map.Entry<?, ?> e : map.entrySet()) {
                sorted.put(String.valueOf(e.getKey()), describe(e.getValue()));
            }

            return "Map" + sorted;
        }

        if (o instanceof Collection<?> col) {
            List<String> elements = new ArrayList<>();

            for (Object e : col) {
                elements.add(describe(e));
            }

            return "List" + elements;
        }

        if (o instanceof Character ch) {
            return "Character:" + (int) ch.charValue();
        }

        String text = String.valueOf(o);

        if (text.matches("(?s).*@[0-9a-f]{4,}$")) {
            text = "(no stable text)";
        }

        return o.getClass().getSimpleName() + ":" + oneLine(text);
    }

    private static String oneLine(String s) {
        if (s == null) {
            return "";
        }

        String flat = s.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
        return flat.length() > 160 ? flat.substring(0, 160) : flat;
    }

    private static String refused(Throwable t) {
        return "refused:" + t.getClass().getSimpleName();
    }

    private static <T> String write(Morphium m, Case<T> c) {
        try {
            c.writer().write(m, c);
            return c.id() + "\twritten";
        } catch (Throwable t) {
            return c.id() + "\t" + refused(t) + "\t" + oneLine(t.getMessage());
        }
    }

    private static <T> String read(Morphium m, Case<T> c) {
        String stored;
        String typed;
        String eq;

        try {
            List<Map<String, Object>> maps = m.createQueryFor(c.type()).f("id").eq(c.id()).asMapList();

            if (maps == null || maps.isEmpty()) {
                stored = "missing";
            } else if (!maps.get(0).containsKey(c.field())) {
                stored = "absent";
            } else {
                stored = describe(maps.get(0).get(c.field()));
            }
        } catch (Throwable t) {
            stored = refused(t);
        }

        try {
            List<T> found = m.createQueryFor(c.type()).f("id").eq(c.id()).asList();
            typed = found == null || found.isEmpty() ? "missing" : describe(c.read().apply(found.get(0)));
        } catch (Throwable t) {
            typed = refused(t);
        }

        try {
            List<T> found = m.createQueryFor(c.type()).f("id").eq(c.id()).f(c.path()).eq(c.match().get()).asList();
            eq = found != null && found.size() == 1 ? "found" : "not found";
        } catch (Throwable t) {
            eq = refused(t);
        }

        return c.id() + "\tstored=" + stored + "\ttyped=" + typed + "\teq=" + eq;
    }

    @Test
    void run() throws Exception {
        String out = System.getProperty("compat.out");
        Assumptions.assumeTrue(out != null, "compat.out is not set: this class only runs from scripts/compat/version-differential.sh");
        String mode = System.getProperty("compat.mode");
        String db = System.getProperty("compat.db");

        if (mode == null || db == null || db.isBlank()) {
            throw new IllegalStateException("compat.mode (write, read or drop) and compat.db are required");
        }

        MorphiumConfig cfg = TestConfig.load();
        Assumptions.assumeFalse(InMemoryDriver.driverName.equals(cfg.driverSettings().getDriverName()),
                                "the data part of the version differential needs a real MongoDB (-Dmorphium.driver=pooled -Dmorphium.uri=...)");
        cfg.connectionSettings().setDatabase(db);
        Morphium morphium = new Morphium(cfg);
        List<String> lines = new ArrayList<>();

        try {
            switch (mode) {
                case "write" -> {
                    for (Case<?> c : cases()) {
                        lines.add(write(morphium, c));
                    }
                }

                case "read" -> {
                    for (Case<?> c : cases()) {
                        lines.add(read(morphium, c));
                    }
                }

                case "drop" -> {
                    morphium.dropCollection(Probe.class);
                    morphium.dropCollection(ShortPrim.class);
                    morphium.dropCollection(CharPrim.class);
                }

                default -> throw new IllegalStateException("compat.mode must be write, read or drop, not " + mode);
            }
        } finally {
            morphium.close();
        }

        Path file = Path.of(out);

        if (file.getParent() != null) {
            Files.createDirectories(file.getParent());
        }

        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8))) {
            for (String line : lines) {
                w.println(line);
            }

            w.println("#complete " + lines.size());
        }
    }
}
