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
import de.caluga.morphium.query.Query;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.InputStream;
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
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The value parity matrix of the Jakarta Data ways of asking (MOR-136), the counterpart of {@code ValueParityMatrixTest} in morphium-core: every value type, written by
 * {@code store()}, is asked for by a derived query method, by a JDQL parameter and by a JDQL literal, with {@code useBsonDateForJavaTime} off and on, on the InMemoryDriver and, with
 * {@code MORPHIUM_TEST_MONGO=host:port}, on a standalone MongoDB with the pooled driver. One row per question in {@code value-parity/expectations-<driver>.tsv}.
 * <p>
 * Why this test exists: an argument that reaches the filter in another form than the one the mapper stored is no error, MongoDB compares different types and the answer is an empty
 * result, or, for a negation, EVERY document ({@code deleteByOwnerNot(String)} deleted all of them, MOR-132; an enum inside {@code $ne} and {@code $in}, MOR-090; an {@code Instant} of
 * a derived query, PR #403). So every cell stores a value and asks for it with a value that is built separately from the one written.
 * <p>
 * A row records two answers:
 * <ul>
 *   <li>{@code answer=}: what the Jakarta way answers;</li>
 *   <li>{@code ref=}: what the core query ({@code Query.f(field).eq(v)}, {@code .ne(v)}, {@code .in(List.of(v))}, {@code .gte(v)} plus {@code .lte(v)}, {@code .gte(v)}) answers on
 *       the same driver.</li>
 * </ul>
 * Each is {@code found} (exactly the stored document), {@code none}, {@code other} (documents, but not exactly the stored one) or {@code refused:<exception>}. Every question carries
 * the cell of its document, so the answers of two cells cannot mix and the collection is not dropped per cell.
 * <p>
 * Two files decide the outcome, as in the core:
 * <ul>
 *   <li>{@code expectations-<driver>.tsv} pins what every cell answers today. A cell that changes fails the test with its old and its new answer. An intended change is made by running
 *       the test and copying {@code target/value-parity/<driver>.tsv} over the file, which makes the change a reviewed diff.</li>
 *   <li>{@code known-gaps.tsv} explains every cell that is WRONG: the answer is not the right one for the stored value ({@code found} for EQ, IN, BETWEEN v..v and {@code >= v},
 *       {@code none} for NE), or it differs from the reference. A wrong cell without a gap fails (a new defect), a gap without a cell fails (a fixed defect whose line has to go). The
 *       sixth field of a gap is a regular expression over the two answers ({@code answer=none ref=found}): a defect that changes its face is not covered by the old line.</li>
 * </ul>
 * The derived cells are the independent path: {@code QueryExecutor} builds the filter by hand and maps the arguments itself. The JDQL parameter cells go through {@code Query.f()} as
 * the reference does, they are a regression guard.
 * <p>
 * Left out, and why:
 * <ul>
 *   <li>{@code Optional}: the mapper refuses to store such a field (pinned by the core matrix), there is no document to ask for.</li>
 *   <li>BETWEEN and {@code >=} for {@code boolean} and for the list fields: a range over a truth value or over a list asks nothing a repository would ask. A list field is asked with
 *       one element (EQ, NE) and with a list of elements (IN).</li>
 *   <li>A derived query for a path ({@code emb.name}, {@code payload.when}): a method name has no syntax for a path, {@code findByEmb_Name} is not parsed. The paths are asked by JDQL
 *       only.</li>
 *   <li>A JDQL literal for a date, a UUID or a {@code byte[]}: JDQL has none.</li>
 * </ul>
 */
class JakartaValueParityMatrixTest {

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

    /**
     * One field per value type. The names are chosen for {@code MethodNameParser}: no {@code Or} or {@code And} in front of a capital inside a name, and no name that ends in an
     * operator ({@code In}, {@code Is}, {@code Not}, {@code Size}, {@code Like}, {@code True}, {@code False}, {@code Null}, {@code Empty}, {@code Between}).
     */
    @Entity(collectionName = "jakarta_value_parity_probe")
    public static class Probe {
        @Id
        public MorphiumId id;
        public String cell;
        public String str;
        public int intNum;
        public long longNum;
        public double doubleNum;
        public boolean bool;
        public MorphiumId mid;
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
        public Date date;
        public Calendar cal;
        public Timestamp ts;
        public Emb emb;
        public List<String> strs;
        public List<Instant> instants;
        public List<Color> ens;
        public List<BigDecimal> bds;
        public List<UUID> uuids;
        public Map<String, Object> payload;
    }

    static class ProbeRepo extends AbstractMorphiumRepository<Probe, MorphiumId> {
        ProbeRepo(Morphium morphium) {
            super(new RepositoryMetadata(Probe.class, MorphiumId.class, "id"));
            setMorphium(morphium);
        }
    }

    /** a JDQL literal for the value of a case: the way of asking it is recorded as, and the text of the literal (the id of the document is known only when it is stored) */
    private record Literal(String way, Function<MorphiumId, String> text) {
        static Literal of(String text) {
            return new Literal("jdql.literal.EQ", id -> text);
        }

        static Literal of(String kind, String text) {
            return new Literal("jdql.literal." + kind + ".EQ", id -> text);
        }
    }

    /**
     * One value type: the Java field, the path that is asked for, the value that is written ({@code null}: the id of the document is the value) and the value it is asked with.
     * {@code match} builds a NEW object each time.
     */
    private record Case(String name, String field, String path, Supplier<Object> write, Function<MorphiumId, Object> match, boolean derived, boolean range, List<Literal> literals) {
        static Case of(String field, Supplier<Object> value, Literal... literals) {
            return new Case(field, field, field, value, id -> value.get(), true, true, List.of(literals));
        }

        /** a list field: written as a list, asked with one element */
        static Case list(String field, Supplier<Object> element, Literal... literals) {
            return new Case(field + "[elem]", field, field, () -> new ArrayList<>(List.of(element.get())), id -> element.get(), true, false, List.of(literals));
        }

        /** a path into a field: JDQL only */
        static Case path(String field, String suffix, Supplier<Object> write, Supplier<Object> match) {
            return new Case(field + suffix, field, field + suffix, write, id -> match.get(), false, true, List.of());
        }

        Case noRange() {
            return new Case(name, field, path, write, match, derived, false, literals);
        }
    }

    private enum Op {
        EQ("", "=", "found"), NE("Not", "<>", "none"), IN("In", "IN", "found"), BETWEEN("Between", "BETWEEN", "found"), GTE("GreaterThanEqual", ">=", "found");

        /** the suffix of the derived method name */
        final String suffix;
        final String jdql;
        /** the answer that is right for a value that is stored */
        final String right;

        Op(String suffix, String jdql, String right) {
            this.suffix = suffix;
            this.jdql = jdql;
            this.right = right;
        }
    }

    private static final Instant I = Instant.ofEpochSecond(1600000000L, 123_000_000);
    private static final UUID U = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
    private static final String MID = "64f0000000000000000000a1";

    private static Literal[] enumLiterals(Enum<?> constant) {
        return new Literal[] {
            Literal.of("bare", constant.name()),
            Literal.of("qualified", constant.getDeclaringClass().getCanonicalName() + "." + constant.name()),
            Literal.of("quoted", "'" + constant.name() + "'")
        };
    }

    private static List<Case> cases() {
        List<Case> c = new ArrayList<>();
        // the cases the core matrix does not have
        c.add(Case.of("str", () -> new String("text"), Literal.of("'text'")));
        c.add(Case.of("intNum", () -> 42, Literal.of("42")));
        c.add(Case.of("longNum", () -> 1234567890123L, Literal.of("1234567890123"), Literal.of("suffix", "1234567890123L")));
        c.add(Case.of("doubleNum", () -> 0.1d, Literal.of("0.1"), Literal.of("suffix", "0.1d")));
        c.add(Case.of("bool", () -> true, Literal.of("true")).noRange());
        c.add(Case.of("mid", () -> new MorphiumId(MID), Literal.of("'" + MID + "'")));
        // MOR-132: the String form of an id for a field declared as MorphiumId, a plain field and the id of the entity
        c.add(new Case("mid[string]", "mid", "mid", () -> new MorphiumId(MID), id -> new String(MID), true, true, List.of()));
        c.add(new Case("id", "id", "id", null, id -> new MorphiumId(id.toString()), true, true, List.of()));
        c.add(new Case("id[string]", "id", "id", null, MorphiumId::toString, true, true, List.of(new Literal("jdql.literal.EQ", id -> "'" + id + "'"))));
        // the cases of the core matrix
        c.add(Case.of("instant", () -> I));
        c.add(Case.of("instantNanos", () -> Instant.ofEpochSecond(1600000000L, 123_456_789)));
        c.add(Case.of("ldt", () -> LocalDateTime.of(2026, 8, 25, 21, 43, 24)));
        c.add(Case.of("ld", () -> LocalDate.of(2026, 8, 25)));
        c.add(Case.of("lt", () -> LocalTime.of(21, 43, 24)));
        c.add(Case.of("en", () -> Color.RED, enumLiterals(Color.RED)));
        c.add(Case.of("enOrd", () -> Color.GREEN, enumLiterals(Color.GREEN)));
        c.add(Case.of("enToString", () -> Loud.B, enumLiterals(Loud.B)));
        c.add(Case.of("uuid", () -> UUID.fromString(U.toString())));
        // 0.1 has no exact double, 2.5 has: one sample per type gives a green cell for a broken pair
        c.add(Case.of("bd", () -> new BigDecimal("0.1"), Literal.of("0.1")));
        c.add(Case.of("bdExact", () -> new BigDecimal("2.5"), Literal.of("2.5")));
        c.add(Case.of("bdBig", () -> new BigDecimal("12345678901234567890.123456789"), Literal.of("12345678901234567890.123456789")));
        c.add(Case.of("bi", () -> new BigInteger("12345678901234567890"), Literal.of("12345678901234567890")));
        c.add(Case.of("bytes", () -> new byte[] {1, 2, 3}));
        c.add(Case.of("ch", () -> 'A', Literal.of("'A'")));
        c.add(Case.of("sh", () -> (short) 7, Literal.of("7")));
        c.add(Case.of("by", () -> (byte) 3, Literal.of("3")));
        c.add(Case.of("fl", () -> 0.1f, Literal.of("0.1"), Literal.of("suffix", "0.1f")));
        c.add(Case.of("date", () -> new Date(1600000000123L)));
        c.add(Case.of("cal", () -> {
            Calendar cal = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
            cal.setTimeInMillis(1600000000123L);
            return cal;
        }));
        c.add(Case.of("ts", () -> new Timestamp(1600000000123L)));
        c.add(Case.of("emb", () -> new Emb("a", 3)).noRange());
        c.add(Case.path("emb", ".name", () -> new Emb("a", 3), () -> new String("a")));
        c.add(Case.list("strs", () -> new String("a"), Literal.of("'a'")));
        c.add(Case.list("instants", () -> I));
        c.add(Case.list("ens", () -> Color.RED, enumLiterals(Color.RED)));
        c.add(Case.list("bds", () -> new BigDecimal("0.1")));
        c.add(Case.list("uuids", () -> UUID.fromString(U.toString())));
        c.add(Case.path("payload", ".when", () -> new LinkedHashMap<>(Map.of("when", I)), () -> I));
        c.add(Case.path("payload", ".e", () -> new LinkedHashMap<>(Map.of("e", Color.RED)), () -> Color.RED));
        c.add(Case.path("payload", ".bd", () -> new LinkedHashMap<>(Map.of("bd", new BigDecimal("0.1"))), () -> new BigDecimal("0.1")));
        c.add(Case.path("payload", ".u", () -> new LinkedHashMap<>(Map.of("u", U)), () -> UUID.fromString(U.toString())));
        return c;
    }

    static Stream<String> drivers() {
        return System.getenv("MORPHIUM_TEST_MONGO") == null ? Stream.of("inmem") : Stream.of("inmem", "mongo");
    }

    private static Morphium morphium(String driver) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("mor136_" + System.nanoTime());

        if (driver.equals("mongo")) {
            String[] hp = System.getenv("MORPHIUM_TEST_MONGO").split(":");
            cfg.clusterSettings().addHostToSeed(hp[0], Integer.parseInt(hp[1]));
            cfg.driverSettings().setDriverName("PooledDriver");
        } else {
            cfg.clusterSettings().addHostToSeed("localhost");
            cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        }

        return new Morphium(cfg);
    }

    /**
     * What a way of asking answers: {@code found}, {@code none}, {@code other} or {@code refused:<class of the exception>}, without its message: the message is not the contract and
     * changes with every release.
     */
    private static String answer(MorphiumId stored, Callable<Object> question) {
        try {
            List<?> found = (List<?>) question.call();

            if (found.isEmpty()) {
                return "none";
            }

            return found.size() == 1 && found.get(0) instanceof Probe p && stored.equals(p.id) ? "found" : "other";
        } catch (Throwable t) {
            Throwable r = t;

            while (r.getCause() != null && r.getCause() != r && (r.getMessage() == null || r instanceof java.lang.reflect.InvocationTargetException || r.getClass().getSimpleName().equals("RuntimeException") || r.getClass().getSimpleName().equals("MorphiumDriverException"))) {
                r = r.getCause();
            }

            return "refused:" + r.getClass().getSimpleName();
        }
    }

    /** the reference: the core query with the cell and the operator, every value built anew */
    private static List<Probe> reference(Morphium m, String cell, Case c, Op op, MorphiumId id) {
        Query<Probe> q = m.createQueryFor(Probe.class).f("cell").eq(cell);
        Object v = c.match().apply(id);

        switch (op) {
            case EQ -> q.f(c.path()).eq(v);
            case NE -> q.f(c.path()).ne(v);
            case IN -> q.f(c.path()).in(new ArrayList<>(List.of(v)));
            case BETWEEN -> q.f(c.path()).gte(v).f(c.path()).lte(c.match().apply(id));
            case GTE -> q.f(c.path()).gte(v);
        }

        return q.asList();
    }

    private static Object[] arguments(String cell, Case c, Op op, MorphiumId id) {
        Object v = c.match().apply(id);

        return switch (op) {
            case IN -> new Object[] {cell, new ArrayList<>(List.of(v))};
            case BETWEEN -> new Object[] {cell, v, c.match().apply(id)};
            default -> new Object[] {cell, v};
        };
    }

    /** {@code findByCellAndXBetween(cell, a, b)}: the method name is parsed, as the generated repository method hands it over */
    private static Object derived(ProbeRepo repo, String cell, Case c, Op op, MorphiumId id) {
        String method = "findByCellAnd" + Character.toUpperCase(c.field().charAt(0)) + c.field().substring(1) + op.suffix;
        return QueryMethodBridge.executeQuery(repo, method, arguments(cell, c, op, id), false, false, false, false);
    }

    private static Object jdql(ProbeRepo repo, String jdql, String paramMapSpec, Object... args) {
        return JdqlMethodBridge.executeJdql(repo, jdql, paramMapSpec, -1, -1, -1, -1, args, false, false, false, false, false, "", false, null);
    }

    /** {@code WHERE cell = ?1 AND x BETWEEN ?2 AND ?3} */
    private static Object jdqlParam(ProbeRepo repo, String cell, Case c, Op op, MorphiumId id) {
        String condition = op == Op.BETWEEN ? c.path() + " BETWEEN ?2 AND ?3" : c.path() + " " + op.jdql + " ?2";
        return jdql(repo, "WHERE cell = ?1 AND " + condition, "", arguments(cell, c, op, id));
    }

    private static List<Op> ops(Case c) {
        return c.range() ? List.of(Op.values()) : List.of(Op.EQ, Op.NE, Op.IN);
    }

    /** the rows of one case: the way of asking and its two answers */
    private static Map<String, String> ask(Morphium m, ProbeRepo repo, Case c, String cell) throws Exception {
        Probe p = new Probe();
        p.id = new MorphiumId();
        p.cell = cell;

        if (c.write() != null) {
            Probe.class.getField(c.field()).set(p, c.write().get());
        }

        m.store(p);
        MorphiumId id = p.id;
        Map<String, String> rows = new LinkedHashMap<>();
        Map<Op, String> refs = new LinkedHashMap<>();

        for (Op op : ops(c)) {
            refs.put(op, answer(id, () -> reference(m, cell, c, op, id)));
        }

        if (c.derived()) {
            for (Op op : ops(c)) {
                rows.put("derived." + op, "answer=" + answer(id, () -> derived(repo, cell, c, op, id)) + " ref=" + refs.get(op));
            }
        }

        for (Op op : ops(c)) {
            rows.put("jdql.param." + op, "answer=" + answer(id, () -> jdqlParam(repo, cell, c, op, id)) + " ref=" + refs.get(op));
        }

        rows.put("jdql.named.EQ", "answer=" + answer(id, () -> jdql(repo, "WHERE cell = :c AND " + c.path() + " = :v", "c:0,v:1", arguments(cell, c, Op.EQ, id))) + " ref=" + refs.get(Op.EQ));

        for (Literal literal : c.literals()) {
            rows.put(literal.way(), "answer=" + answer(id, () -> jdql(repo, "WHERE cell = ?1 AND " + c.path() + " = " + literal.text().apply(id), "", cell)) + " ref=" + refs.get(Op.EQ));
        }

        return rows;
    }

    /** the operator of a way of asking is its last part: {@code derived.BETWEEN}, {@code jdql.literal.bare.EQ} */
    private static boolean isWrong(String way, String answers) {
        Op op = Op.valueOf(way.substring(way.lastIndexOf('.') + 1));
        return !answers.equals("answer=" + op.right + " ref=" + op.right);
    }

    private record Gap(String ledger, String flag, Pattern name, Pattern way, Pattern driver, Pattern answers, String note) {
        boolean covers(String drv, String flagOfRow, String nameOfRow, String wayOfRow, String answersOfRow) {
            return driver.matcher(drv).matches() && name.matcher(nameOfRow).matches() && way.matcher(wayOfRow).matches() && (flag.equals("any") || flag.equals(flagOfRow))
                && answers.matcher(answersOfRow).matches();
        }
    }

    private static List<String> resource(String name) throws IOException {
        try (InputStream in = JakartaValueParityMatrixTest.class.getResourceAsStream("/value-parity/" + name)) {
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
            assertTrue(p.length == 7, "known-gaps.tsv: seven tab separated fields expected (ledger, flag, case, way, driver, answers, note): " + l);
            gaps.add(new Gap(p[0], p[1], Pattern.compile(p[2]), Pattern.compile(p[3]), Pattern.compile(p[4]), Pattern.compile(p[5]), p[6]));
        }

        return gaps;
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void everyValueIsFoundByEveryJakartaWayOfAsking(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            String drv = m.getDriver().getName();
            boolean original = m.getConfig().objectMappingSettings().isUseBsonDateForJavaTime();
            ProbeRepo repo = new ProbeRepo(m);
            // key: flag, case, way of asking
            Map<String, String> actual = new LinkedHashMap<>();
            int n = 0;

            try {
                for (boolean flag : new boolean[] {false, true}) {
                    m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(flag);

                    for (Case c : cases()) {
                        for (Map.Entry<String, String> row : ask(m, repo, c, drv + "-" + flag + "-" + n++).entrySet()) {
                            actual.put(flag + "\t" + c.name() + "\t" + row.getKey(), row.getValue());
                        }
                    }
                }
            } finally {
                m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(original);
                // leaves nothing behind on the MongoDB of the run: a database without collections does not exist
                m.dropCollection(Probe.class);
            }

            // what the run saw, for whoever has to update the expectation
            Path out = Path.of("target", "value-parity", drv + ".tsv");
            Files.createDirectories(out.getParent());
            StringBuilder dump = new StringBuilder("# flag\tcase\tway of asking\tanswers (written by JakartaValueParityMatrixTest, copy to src/test/resources/value-parity/expectations-" + drv + ".tsv after review)\n");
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

            for (Map.Entry<String, String> e : actual.entrySet()) {
                String[] k = e.getKey().split("\t");

                if (!isWrong(k[2], e.getValue())) {
                    continue;
                }

                Gap hit = gaps.stream().filter(g -> g.covers(drv, k[0], k[1], k[2], e.getValue())).findFirst().orElse(null);

                if (hit == null) {
                    unexplained.add(e.getKey().replace('\t', ' ') + " -> " + e.getValue());
                } else {
                    used.add(hit);
                }
            }

            List<String> stale = new ArrayList<>();

            for (Gap g : gaps) {
                if (g.driver().matcher(drv).matches() && !used.contains(g)) {
                    stale.add(g.ledger() + " (" + g.name() + " / " + g.way() + " / flag " + g.flag() + " / " + g.answers() + "): " + g.note());
                }
            }

            // 3. a gap names a task that exists; MOR-NEW-<n> is the placeholder of a gap whose task is not created yet
            Path ledger = Path.of("..", "docs", "tasks", "ledger.yaml");
            List<String> unknownLedger = new ArrayList<>();

            if (Files.exists(ledger)) {
                String text = Files.readString(ledger);

                for (Gap g : gaps) {
                    if (!g.ledger().matches("MOR-NEW-\\d+") && !text.contains("id: " + g.ledger()) && !unknownLedger.contains(g.ledger())) {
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
                msg.append(unexplained.size()).append(" wrong cell(s) on ").append(drv).append(" without a known gap (a stored value that a Jakarta way does not find, or answers differently than Query.f(); add a gap with a ledger task, or fix it) (first 30):\n")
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
