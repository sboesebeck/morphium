package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.EnumType;
import de.caluga.morphium.annotations.Enumerated;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.query.ReturnDocument;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The value parity matrix: every value type, written by every way that writes, compared by every way that compares, on every driver of the run, with {@code useBsonDateForJavaTime} off
 * and on. One row per cell, one column per way of comparing, in {@code value-parity/expectations-<driver>.tsv}.
 * <p>
 * Why this test exists: a value can be stored in one form by one way and asked for in another by the next, and nothing says so: MongoDB compares different types without an error and
 * the answer is an empty result (an {@code Instant} written by a raw command and asked for by {@code createQueryFor}, an enum that is stored by its ordinal and filtered by its name).
 * A test that reads with the code that wrote proves nothing for this, so every cell writes with ONE way and finds with the OTHER ways, and the value it asks with is built separately
 * from the one it wrote (a {@code byte[]} is found by identity on the InMemoryDriver and by value on mongod).
 * <p>
 * Two files decide the outcome:
 * <ul>
 *   <li>{@code expectations-<driver>.tsv} pins what every cell does today. A cell that changes fails the test with the cells and their old and new answer. An intended change is
 *       made by running the test, looking at {@code target/value-parity/<driver>.tsv} and copying it over, which makes the change a reviewed diff.</li>
 *   <li>{@code known-gaps.tsv} explains every cell that is wrong: a value that was written and is not found by one of the ways, or is not read back as it was. Each gap names a ledger
 *       task. A wrong cell without a gap fails (a new defect), and a gap without a cell fails (a fixed defect whose line has to go). A snapshot alone would bless the defects.</li>
 * </ul>
 * One {@code Morphium} per driver serves all cells on purpose: a defect that depends on what ran before (a raw aggregate on the InMemoryDriver switched a setting off) shows only then.
 * Run it on the InMemoryDriver (default) and on MongoDB ({@code -Dmorphium.driver=pooled -Dmorphium.uri=...}); MongoDB is the reference for the stored form. Since MOR-127 (#336) the InMemoryDriver sends a command
 * through the encoder too, and the {@code shape=} column of the two expectation files is the same; a row where it differs is a defect of the InMemoryDriver.
 */
@Tag("core")
public class ValueParityMatrixTest extends MultiDriverTestBase {
    public enum Color { RED, GREEN, BLUE }

    public enum Loud {
        A, B;

        @Override
        public String toString() {
            return "loud-" + name().toLowerCase();
        }
    }

    @Embedded
    public static class Emb {
        public String name;
        public int n;

        public Emb() {
        }

        public Emb(String name, int n) {
            this.name = name;
            this.n = n;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Emb e && Objects.equals(name, e.name) && n == e.n;
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, n);
        }
    }

    @Entity(collectionName = "value_parity_probe")
    public static class Probe {
        @Id
        public MorphiumId id;
        public String cell;
        public Instant instant;
        public Instant instantNanos;
        public LocalDateTime ldt;
        public LocalDate ld;
        public LocalTime lt;
        public Color en;
        @Enumerated(EnumType.ORDINAL)
        public Color enOrd;
        public Loud enToString;
        public UUID uuid;
        public BigDecimal bd;
        public BigDecimal bdExact;
        public BigDecimal bdBig;
        public BigInteger bi;
        public byte[] bytes;
        public Character ch;
        public Short sh;
        public Byte by;
        public Float fl;
        public Optional<String> opt;
        public Date date;
        public Calendar cal;
        public Timestamp ts;
        public Emb emb;
        public List<Instant> instants;
        public List<Color> ens;
        public List<BigDecimal> bds;
        public List<UUID> uuids;
        public List<Short> shorts;
        public Map<String, Object> payload;
    }

    /**
     * one value type: the Java field, the value that is written, the path that is asked for (field plus suffix), the value it is asked with and the value the field is read back as.
     * {@code match} builds a NEW object each time. {@code read} is {@code write} for every case but one: a {@code Short} in a {@code Map<String, Object>} is stored as an int32 and
     * read as an {@code Integer}, because BSON has no short and the map declares no type (MOR-173, migration guide item 13). That is the documented answer, not a gap.
     */
    private record Case(String name, String field, Supplier<Object> write, String suffix, Supplier<Object> match, Supplier<Object> read) {
        Case(String name, String field, Supplier<Object> write, String suffix, Supplier<Object> match) {
            this(name, field, write, suffix, match, write);
        }

        static Case of(String field, Supplier<Object> value) {
            return new Case(field, field, value, "", value);
        }
    }

    private static final Instant I = Instant.ofEpochSecond(1600000000L, 123_000_000);
    private static final UUID U = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");

    private static List<Case> cases() {
        List<Case> c = new ArrayList<>();
        c.add(Case.of("instant", () -> I));
        c.add(Case.of("instantNanos", () -> Instant.ofEpochSecond(1600000000L, 123_456_789)));
        c.add(Case.of("ldt", () -> LocalDateTime.of(2026, 8, 25, 21, 43, 24)));
        c.add(Case.of("ld", () -> LocalDate.of(2026, 8, 25)));
        c.add(Case.of("lt", () -> LocalTime.of(21, 43, 24)));
        c.add(Case.of("en", () -> Color.RED));
        c.add(Case.of("enOrd", () -> Color.GREEN));
        c.add(Case.of("enToString", () -> Loud.B));
        c.add(Case.of("uuid", () -> U));
        // 0.1 has no exact double, 2.5 has: one sample per type gives a green cell for a broken pair
        c.add(Case.of("bd", () -> new BigDecimal("0.1")));
        c.add(Case.of("bdExact", () -> new BigDecimal("2.5")));
        c.add(Case.of("bdBig", () -> new BigDecimal("12345678901234567890.123456789")));
        c.add(Case.of("bi", () -> new BigInteger("12345678901234567890")));
        c.add(Case.of("bytes", () -> new byte[] {1, 2, 3}));
        c.add(Case.of("ch", () -> 'A'));
        c.add(Case.of("sh", () -> (short) 7));
        c.add(Case.of("by", () -> (byte) 3));
        c.add(Case.of("fl", () -> 0.1f));
        c.add(Case.of("opt", () -> Optional.of("x")));
        c.add(Case.of("date", () -> new Date(1600000000123L)));
        c.add(Case.of("cal", () -> {
            Calendar cal = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
            cal.setTimeInMillis(1600000000123L);
            return cal;
        }));
        c.add(Case.of("ts", () -> new Timestamp(1600000000123L)));
        c.add(Case.of("emb", () -> new Emb("a", 3)));
        c.add(new Case("instants[elem]", "instants", () -> new ArrayList<>(List.of(I)), "", () -> I));
        c.add(new Case("ens[elem]", "ens", () -> new ArrayList<>(List.of(Color.RED)), "", () -> Color.RED));
        c.add(new Case("bds[elem]", "bds", () -> new ArrayList<>(List.of(new BigDecimal("0.1"))), "", () -> new BigDecimal("0.1")));
        c.add(new Case("uuids[elem]", "uuids", () -> new ArrayList<>(List.of(U)), "", () -> U));
        c.add(new Case("payload.when", "payload", () -> new LinkedHashMap<>(Map.of("when", I)), ".when", () -> I));
        c.add(new Case("payload.e", "payload", () -> new LinkedHashMap<>(Map.of("e", Color.RED)), ".e", () -> Color.RED));
        c.add(new Case("payload.bd", "payload", () -> new LinkedHashMap<>(Map.of("bd", new BigDecimal("0.1"))), ".bd", () -> new BigDecimal("0.1")));
        c.add(new Case("payload.u", "payload", () -> new LinkedHashMap<>(Map.of("u", U)), ".u", () -> U));
        // MOR-173: appended, so that the cells before keep their numbers
        c.add(new Case("shorts[elem]", "shorts", () -> new ArrayList<>(List.of((short) 7)), "", () -> (short) 7));
        c.add(new Case("payload.sh", "payload", () -> new LinkedHashMap<>(Map.of("sh", (short) 7)), ".sh", () -> (short) 7, () -> new LinkedHashMap<>(Map.of("sh", 7))));
        return c;
    }

    private static final String[] WRITES = {"store", "query.set", "builder.set", "findOneAndUpdate", "rawUpdate", "rawInsert"};
    private static final String[] COLUMNS = {"f.eq", "f.in", "f.range", "rawQuery", "rawFind", "rawRange", "agg.match", "agg.raw"};

    private static String coll(Morphium m) {
        return m.getMapper().getCollectionName(Probe.class);
    }

    private static String storedName(Morphium m, String javaField) {
        return m.getARHelper().getMongoFieldName(Probe.class, javaField);
    }

    /** the class of the exception, without its message: the message is not the contract and changes with every release */
    private static String run(Callable<Object> c) {
        try {
            return String.valueOf(c.call());
        } catch (Throwable t) {
            Throwable r = t;

            while (r.getCause() != null && r.getCause() != r && (r.getMessage() == null || r instanceof java.lang.reflect.InvocationTargetException || r.getClass().getSimpleName().equals("RuntimeException") || r.getClass().getSimpleName().equals("MorphiumDriverException"))) {
                r = r.getCause();
            }

            return "EX[" + r.getClass().getSimpleName() + "]";
        }
    }

    /** the shape that is stored, as a type name: this is where the drivers and the ways differ */
    private static String shape(Object o) {
        if (o == null) {
            return "null";
        }

        if (o instanceof List<?> l) {
            return "List<" + (l.isEmpty() ? "" : shape(l.get(0))) + ">";
        }

        if (o instanceof Map<?, ?> mp) {
            return mp.containsKey("value") && mp.size() <= 2 ? "Map{value}" : mp.containsKey("type") && mp.containsKey("seconds") ? "Map{instant}" : "Map";
        }

        return o.getClass().getSimpleName();
    }

    private static String describe(Object o) {
        String v = text(o);
        return o == null ? "null" : o.getClass().getSimpleName() + "(" + (v.length() > 50 ? v.substring(0, 50) : v) + ")";
    }

    /** Renders a value without anything that depends on the time zone or the locale of the machine, also inside maps and lists. */
    private static String text(Object o) {
        if (o instanceof byte[] b) {
            return Arrays.toString(b);
        }
        if (o instanceof Calendar c) {
            return "ms=" + c.getTimeInMillis();
        }
        if (o instanceof Date d) {
            return "ms=" + d.getTime();
        }
        if (o instanceof Map<?, ?> map) {
            return map.entrySet().stream().map(e -> text(e.getKey()) + "=" + text(e.getValue())).collect(java.util.stream.Collectors.joining(", ", "{", "}"));
        }
        if (o instanceof java.util.Collection<?> col) {
            return col.stream().map(ValueParityMatrixTest::text).collect(java.util.stream.Collectors.joining(", ", "[", "]"));
        }
        return String.valueOf(o);
    }

    private static List<Map<String, Object>> find(Morphium m, Map<String, Object> filter) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll(m)).setFilter(filter);

        try {
            return find.execute();
        } finally {
            find.releaseConnection();
        }
    }

    private static List<Map<String, Object>> aggregate(Morphium m, List<Map<String, Object>> pipeline) throws Exception {
        AggregateMongoCommand agg = new AggregateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll(m)).setPipeline(pipeline);

        try {
            return agg.execute();
        } finally {
            agg.releaseConnection();
        }
    }

    private static Probe blank(String cell) {
        Probe p = new Probe();
        p.id = new MorphiumId();
        p.cell = cell;
        return p;
    }

    private static void write(Morphium m, String how, Case c, String cell) throws Exception {
        String stored = storedName(m, c.field());
        Object value = c.write().get();

        switch (how) {
            case "store" -> {
                Probe p = blank(cell);
                Field f = Probe.class.getField(c.field());
                f.set(p, value);
                m.store(p);
            }

            case "query.set" -> {
                m.store(blank(cell));
                m.createQueryFor(Probe.class).f("cell").eq(cell).set(c.field(), value);
            }

            case "builder.set" -> {
                m.store(blank(cell));
                m.createQueryFor(Probe.class).f("cell").eq(cell).modify().set(c.field(), value).findOneAndUpdate(ReturnDocument.AFTER);
            }

            case "findOneAndUpdate" -> {
                m.store(blank(cell));
                Map<String, Object> set = new LinkedHashMap<>();
                set.put(c.field(), value);
                m.createQueryFor(Probe.class).f("cell").eq(cell).findOneAndUpdate(Map.of("$set", set), false, true);
            }

            case "rawUpdate" -> {
                m.store(blank(cell));
                UpdateMongoCommand upd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll(m));

                try {
                    upd.addUpdate(Doc.of("cell", cell), Doc.of("$set", Doc.of(stored, value)), null, false, false, null, null, null);
                    upd.execute();
                } finally {
                    upd.releaseConnection();
                }
            }

            case "rawInsert" -> {
                InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll(m))
                .setDocuments(List.of(Doc.of("_id", new MorphiumId(), "cell", cell, stored, value)));

                try {
                    ins.execute();
                } finally {
                    ins.releaseConnection();
                }
            }

            default -> throw new IllegalArgumentException(how);
        }
    }

    private static boolean sameValue(Object a, Object b) {
        if (a instanceof byte[] x && b instanceof byte[] y) {
            return Arrays.equals(x, y);
        }

        if (a instanceof BigDecimal x && b instanceof BigDecimal y) {
            return x.compareTo(y) == 0;
        }

        if (a instanceof Calendar x && b instanceof Calendar y) {
            return x.getTimeInMillis() == y.getTimeInMillis();
        }

        return Objects.equals(a, b);
    }

    /** one cell: what the way wrote and what each way of comparing answers, as one line */
    private static String cell(Morphium m, String drv, boolean flag, Case c, String how, int n) {
        String cell = drv + "-" + flag + "-" + n;
        String stored = storedName(m, c.field());
        String path = stored + c.suffix();
        String javaPath = c.field() + c.suffix();
        Map<String, String> r = new LinkedHashMap<>();
        r.put("write", run(() -> {
            write(m, how, c, cell);
            return "ok";
        }));
        r.put("shape", run(() -> {
            List<Map<String, Object>> found = find(m, Doc.of("cell", cell));
            return found.isEmpty() ? "NO_DOC" : shape(found.get(0).get(stored));
        }));
        // every answer asks with a NEW object, never with the one that was written
        r.put("f.eq", run(() -> m.createQueryFor(Probe.class).f("cell").eq(cell).f(javaPath).eq(c.match().get()).countAll()));
        r.put("f.in", run(() -> m.createQueryFor(Probe.class).f("cell").eq(cell).f(javaPath).in(List.of(c.match().get())).countAll()));
        r.put("f.range", run(() -> m.createQueryFor(Probe.class).f("cell").eq(cell).f(javaPath).gte(c.match().get()).f(javaPath).lte(c.match().get()).countAll()));
        r.put("rawQuery", run(() -> {
            Map<String, Object> q = new LinkedHashMap<>();
            q.put("cell", cell);
            q.put(path, c.match().get());
            return m.createQueryFor(Probe.class).rawQuery(q).countAll();
        }));
        r.put("rawFind", run(() -> find(m, Doc.of("cell", cell, path, c.match().get())).size()));
        r.put("rawRange", run(() -> find(m, Doc.of("cell", cell, path, Doc.of("$gte", c.match().get(), "$lte", c.match().get()))).size()));
        r.put("agg.match", run(() -> {
            Query<Probe> q = m.createQueryFor(Probe.class).f("cell").eq(cell).f(javaPath).eq(c.match().get());
            return m.createAggregator(Probe.class, Map.class).match(q).aggregateMap().size();
        }));
        r.put("agg.raw", run(() -> aggregate(m, List.of(Doc.of("$match", Doc.of("cell", cell, path, c.match().get())))).size()));
        r.put("back", run(() -> {
            Probe p = m.createQueryFor(Probe.class).f("cell").eq(cell).get();

            if (p == null) {
                return "NO_DOC";
            }

            Object got = Probe.class.getField(c.field()).get(p);
            return sameValue(got, c.read().get()) ? "same" : "DIFF:" + describe(got);
        }));
        StringBuilder line = new StringBuilder();
        r.forEach((k, v) -> line.append(k).append('=').append(v).append(' '));
        return line.toString().trim();
    }

    /** a cell is wrong if the value was written and a way does not find it, or it does not come back as it was written */
    private static boolean isWrong(Map<String, String> answers) {
        if (!"ok".equals(answers.get("write"))) {
            return false;   // a refused write is a decision, it is pinned by the expectation
        }

        for (String col : COLUMNS) {
            if (!"1".equals(answers.get(col))) {
                return true;
            }
        }

        return !"same".equals(answers.get("back"));
    }

    private static Map<String, String> parse(String signature) {
        Map<String, String> m = new LinkedHashMap<>();

        for (String part : signature.split(" (?=[A-Za-z.]+=)")) {
            int eq = part.indexOf('=');
            m.put(part.substring(0, eq), part.substring(eq + 1));
        }

        return m;
    }

    /** the key of a row: flag, case, way of writing */
    private record Row(boolean flag, String name, String how) {
        String key() {
            return flag + "\t" + name + "\t" + how;
        }
    }

    private record Gap(String ledger, String flag, Pattern name, Pattern how, Pattern driver, Pattern columns, String note) {
        boolean covers(String drv, Row row, Map<String, String> answers) {
            if (!driver.matcher(drv).matches() || !name.matcher(row.name()).matches() || !how.matcher(row.how()).matches()) {
                return false;
            }

            if (!flag.equals("any") && !flag.equals(String.valueOf(row.flag()))) {
                return false;
            }

            // the gap names the columns it explains; a wrong column that it does not name is not explained
            for (String col : COLUMNS) {
                if (!"1".equals(answers.get(col)) && !columns.matcher(col).matches()) {
                    return false;
                }
            }

            return "same".equals(answers.get("back")) || columns.matcher("back").matches();
        }
    }

    private static List<String> resource(String name) throws IOException {
        try (InputStream in = ValueParityMatrixTest.class.getResourceAsStream("/value-parity/" + name)) {
            if (in == null) {
                return List.of();
            }

            List<String> lines = new ArrayList<>();

            for (String l : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                if (!l.isBlank() && !l.startsWith("#")) {
                    lines.add(l);
                }
            }

            return lines;
        }
    }

    private static List<Gap> gaps() throws IOException {
        List<Gap> gaps = new ArrayList<>();

        for (String l : resource("known-gaps.tsv")) {
            String[] p = l.split("\t", -1);
            assertTrue(p.length == 7, "known-gaps.tsv: seven tab separated fields expected (ledger, flag, case, way, driver, columns, note): " + l);
            gaps.add(new Gap(p[0], p[1], Pattern.compile(p[2]), Pattern.compile(p[3]), Pattern.compile(p[4]), Pattern.compile(p[5]), p[6]));
        }

        return gaps;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everyValueIsFoundByEveryWayThatShouldFindIt(Morphium m) throws Exception {
        try (m) {
            String drv = m.getDriver().getName();
            boolean original = m.getConfig().objectMappingSettings().isUseBsonDateForJavaTime();
            m.dropCollection(Probe.class);
            Map<String, String> actual = new LinkedHashMap<>();
            Map<String, Map<String, String>> answers = new LinkedHashMap<>();
            int n = 0;

            for (boolean flag : new boolean[] {false, true}) {
                m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(flag);

                for (Case c : cases()) {
                    for (String how : WRITES) {
                        String signature = cell(m, drv, flag, c, how, n++);
                        Row row = new Row(flag, c.name(), how);
                        actual.put(row.key(), signature);
                        answers.put(row.key(), parse(signature));
                    }
                }
            }

            m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(original);

            // what the run saw, for whoever has to update the expectation
            Path out = Path.of("target", "value-parity", drv + ".tsv");
            Files.createDirectories(out.getParent());
            StringBuilder dump = new StringBuilder("# flag\tcase\tway\tanswers (written by ValueParityMatrixTest, copy to src/test/resources/value-parity/expectations-" + drv + ".tsv after review)\n");
            actual.forEach((k, v) -> dump.append(k).append('\t').append(v).append('\n'));
            Files.writeString(out, dump.toString(), StandardCharsets.UTF_8);

            // 1. the pinned answers
            Map<String, String> expected = new LinkedHashMap<>();

            for (String l : resource("expectations-" + drv + ".tsv")) {
                int third = l.indexOf('\t', l.indexOf('\t', l.indexOf('\t') + 1) + 1);
                expected.put(l.substring(0, third), l.substring(third + 1));
            }

            List<String> changed = new ArrayList<>();

            for (Map.Entry<String, String> e : actual.entrySet()) {
                String was = expected.get(e.getKey());

                if (!e.getValue().equals(was)) {
                    changed.add(e.getKey().replace('\t', ' ') + "\n    expected: " + was + "\n    actual:   " + e.getValue());
                }
            }

            for (String k : expected.keySet()) {
                if (!actual.containsKey(k)) {
                    changed.add(k.replace('\t', ' ') + "\n    expected: " + expected.get(k) + "\n    actual:   (cell no longer exists)");
                }
            }

            // 2. every wrong cell is explained by a known gap, and every gap explains a cell
            List<Gap> gaps = gaps();
            List<String> unexplained = new ArrayList<>();
            Set<Gap> used = new LinkedHashSet<>();

            for (Map.Entry<String, Map<String, String>> e : answers.entrySet()) {
                String[] k = e.getKey().split("\t");
                Row row = new Row(Boolean.parseBoolean(k[0]), k[1], k[2]);

                if (!isWrong(e.getValue())) {
                    continue;
                }

                Gap hit = gaps.stream().filter(g -> g.covers(drv, row, e.getValue())).findFirst().orElse(null);

                if (hit == null) {
                    unexplained.add(e.getKey().replace('\t', ' ') + " -> " + actual.get(e.getKey()));
                } else {
                    used.add(hit);
                }
            }

            List<String> stale = new ArrayList<>();

            for (Gap g : gaps) {
                if (g.driver().matcher(drv).matches() && !used.contains(g)) {
                    stale.add(g.ledger() + " (" + g.name() + " / " + g.how() + " / flag " + g.flag() + "): " + g.note());
                }
            }

            // 3. a gap names a task that exists
            Path ledger = Path.of("..", "docs", "tasks", "ledger.yaml");
            List<String> unknownLedger = new ArrayList<>();

            if (Files.exists(ledger)) {
                String text = Files.readString(ledger);

                for (Gap g : gaps) {
                    if (!text.contains("id: " + g.ledger())) {
                        unknownLedger.add(g.ledger());
                    }
                }
            }

            StringBuilder msg = new StringBuilder();

            if (!changed.isEmpty()) {
                msg.append(changed.size()).append(" cell(s) changed on ").append(drv).append(" (first 30; target/value-parity/").append(drv).append(".tsv has all, copy it over src/test/resources/value-parity/expectations-").append(drv)
                .append(".tsv if the change is intended):\n").append(String.join("\n", changed.subList(0, Math.min(30, changed.size())))).append('\n');
            }

            if (!unexplained.isEmpty()) {
                msg.append(unexplained.size()).append(" wrong cell(s) on ").append(drv).append(" without a known gap (a value that is written and not found, or not read back as written; add a gap with a ledger task, or fix it) (first 30):\n")
                .append(String.join("\n", unexplained.subList(0, Math.min(30, unexplained.size())))).append('\n');
            }

            if (!stale.isEmpty()) {
                msg.append(stale.size()).append(" known gap(s) explain no cell on ").append(drv).append(" any more (fixed? remove the line):\n").append(String.join("\n", stale)).append('\n');
            }

            if (!unknownLedger.isEmpty()) {
                msg.append("known-gaps.tsv names ledger tasks that do not exist: ").append(unknownLedger).append('\n');
            }

            if (msg.length() > 0) {
                fail(msg.toString());
            }
        }
    }
}
