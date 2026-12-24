package de.caluga.morphium.data.compat;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.data.AbstractMorphiumRepository;
import de.caluga.morphium.data.JdqlMethodBridge;
import de.caluga.morphium.data.RepositoryMetadata;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Recorder of the version differential (MOR-135), JDQL part: generates JDQL texts (operand shape x field type x operator), runs each on the InMemoryDriver and
 * writes what the version under test answers to the file named by the system property {@code compat.out}. It asserts nothing: {@code
 * scripts/compat/version-differential.sh} copies this file unchanged into a checkout of the previous release, runs it on both sides and compares the two files.
 * <p>
 * The file therefore uses only API that the previous release has too (no reflection): keep it that way, a call that the previous release lacks breaks the tool.
 * It is tagged {@code compat} and skipped without {@code compat.out}, so no regular suite runs it.
 * <p>
 * Not generated: subqueries, functions (LOWER, LENGTH, ...), arithmetic, ORDER BY, SELECT clauses and aggregates, UPDATE and DELETE statements, paging, nested
 * properties, collection-valued fields and several parameters of different types in one text.
 */
@Tag("compat")
class VersionDifferentialJdqlTest {

    /** nested, so that the recorder stays one file; the qualified constant is written with dots, as an application writes it */
    enum Status { PENDING, ACTIVE, DONE }

    @Entity(collectionName = "compat_jdql_doc")
    static class Doc {
        @Id
        private String id;
        private String name;
        private int qty;
        private long total;
        private boolean active;
        private Status status;
        private Instant created;

        Doc() {}

        Doc(String id, String name, int qty, long total, boolean active, Status status, Instant created) {
            this.id = id;
            this.name = name;
            this.qty = qty;
            this.total = total;
            this.active = active;
            this.status = status;
            this.created = created;
        }

        String id() {
            return id;
        }
    }

    static class DocRepo extends AbstractMorphiumRepository<Doc, String> {
        DocRepo(Morphium morphium) {
            super(new RepositoryMetadata(Doc.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    private static final Instant T0 = Instant.ofEpochSecond(1600000000L);

    /** one generated text with its arguments; {@code spec} is the paramMapSpec of the bridge ("" for ordinal parameters and for no parameters) */
    private record Probe(String text, String spec, Object[] args) {
    }

    /** an operand: how it is written, and (for a parameter) the argument per field */
    private record Shape(String name, String literal, boolean ordinal, boolean named, boolean stringArgument) {
        boolean isParameter() {
            return ordinal || named;
        }
    }

    private record Field(String name, Object argument, String stringArgument) {
    }

    private static List<Shape> shapes() {
        List<Shape> s = new ArrayList<>();
        s.add(new Shape("string literal", "'PENDING'", false, false, false));
        s.add(new Shape("string literal (number)", "'2'", false, false, false));
        s.add(new Shape("number literal", "2", false, false, false));
        s.add(new Shape("boolean literal", "true", false, false, false));
        s.add(new Shape("bare word", "alpha", false, false, false));
        s.add(new Shape("bare enum constant", "PENDING", false, false, false));
        s.add(new Shape("qualified enum constant", Status.class.getName().replace('$', '.') + ".PENDING", false, false, false));
        s.add(new Shape("positional parameter", null, true, false, false));
        s.add(new Shape("named parameter", null, false, true, false));
        s.add(new Shape("named parameter (String argument)", null, false, true, true));
        return s;
    }

    private static List<Field> fields() {
        List<Field> f = new ArrayList<>();
        f.add(new Field("name", "PENDING", "PENDING"));
        f.add(new Field("qty", 2, "2"));
        f.add(new Field("total", 2L, "2"));
        f.add(new Field("active", true, "true"));
        f.add(new Field("status", Status.PENDING, "PENDING"));
        f.add(new Field("created", T0, T0.toString()));
        return f;
    }

    /** the operator templates: {F} is the field, {X} the operand, {Y} the second operand of BETWEEN (the same value again), {L} the list of IN */
    private static List<String> templates() {
        List<String> t = new ArrayList<>();
        t.add("WHERE {F} = {X}");
        t.add("WHERE {F} <> {X}");
        t.add("WHERE {F} < {X}");
        t.add("WHERE {F} >= {X}");
        t.add("WHERE {F} IN {L}");
        t.add("WHERE {F} NOT IN {L}");
        t.add("WHERE {F} BETWEEN {X} AND {Y}");
        t.add("WHERE {F} LIKE {X}");
        t.add("WHERE {F} IS NULL");
        t.add("WHERE {F} IS NOT NULL");
        t.add("WHERE NOT {F} = {X}");
        t.add("WHERE NOT ({F} = {X})");
        t.add("WHERE {F} = {X} AND id <> 'j2' OR id = 'j5'");
        t.add("WHERE {F} = {X} AND (id <> 'j2' OR id = 'j5')");
        t.add("WHERE id = 'j5' OR {F} = {X} AND id <> 'j2'");
        t.add("WHERE (id = 'j5' OR {F} = {X}) AND id <> 'j2'");
        return t;
    }

    private static List<Probe> probes() {
        Map<String, Probe> out = new LinkedHashMap<>();

        for (Shape shape : shapes()) {
            for (Field field : fields()) {
                for (String template : templates()) {
                    Probe p = probe(shape, field, template);
                    out.putIfAbsent(p.text() + "\t" + render(p.args()), p);
                }
            }
        }

        return new ArrayList<>(out.values());
    }

    private static Probe probe(Shape shape, Field field, String template) {
        String text = template.replace("{F}", field.name());
        boolean two = template.contains("{Y}");
        boolean list = template.contains("{L}");

        if (!template.contains("{X}") && !list) {
            return new Probe(text, "", new Object[0]);
        }

        if (!shape.isParameter()) {
            return new Probe(text.replace("{L}", "(" + shape.literal() + ")").replace("{X}", shape.literal()).replace("{Y}", shape.literal()), "", new Object[0]);
        }

        Object argument = shape.stringArgument() ? field.stringArgument() : field.argument();
        String first = shape.ordinal() ? "?1" : ":p";
        String second = shape.ordinal() ? "?2" : ":q";

        if (list) {
            List<Object> values = new ArrayList<>();
            values.add(argument);
            return new Probe(text.replace("{L}", first), shape.ordinal() ? "" : "p:0", new Object[] {values});
        }

        if (two) {
            return new Probe(text.replace("{X}", first).replace("{Y}", second), shape.ordinal() ? "" : "p:0,q:1", new Object[] {argument, argument});
        }

        return new Probe(text.replace("{X}", first), shape.ordinal() ? "" : "p:0", new Object[] {argument});
    }

    private static String render(Object[] args) {
        StringBuilder b = new StringBuilder("[");

        for (int i = 0; i < args.length; i++) {
            b.append(i == 0 ? "" : ", ").append(render(args[i]));
        }

        return b.append(']').toString();
    }

    private static String render(Object o) {
        if (o == null) {
            return "null";
        }

        if (o instanceof Collection<?> c) {
            StringBuilder b = new StringBuilder("List(");
            boolean firstElement = true;

            for (Object e : c) {
                b.append(firstElement ? "" : ", ").append(render(e));
                firstElement = false;
            }

            return b.append(')').toString();
        }

        return o.getClass().getSimpleName() + ":" + o;
    }

    private static String oneLine(String s) {
        if (s == null) {
            return "";
        }

        String flat = s.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
        return flat.length() > 80 ? flat.substring(0, 80) : flat;
    }

    private static String answer(DocRepo repo, Probe p) {
        try {
            Object result = JdqlMethodBridge.executeJdql(repo, p.text(), p.spec(), -1, -1, -1, -1, p.args(), false, false, false, false, false, "", false, null);

            if (!(result instanceof Collection<?> rows)) {
                return "rows:?" + (result == null ? "null" : result.getClass().getSimpleName()) + "\t";
            }

            TreeSet<String> ids = new TreeSet<>();

            for (Object row : rows) {
                ids.add(row instanceof Doc d ? d.id() : "?" + row);
            }

            return "rows:" + String.join(",", ids) + "\t";
        } catch (Throwable t) {
            return "refused:" + t.getClass().getSimpleName() + "\t" + oneLine(t.getMessage());
        }
    }

    @Test
    void recordAnswers() throws Exception {
        String out = System.getProperty("compat.out");
        Assumptions.assumeTrue(out != null, "compat.out is not set: this class only runs from scripts/compat/version-differential.sh");

        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("compat_jdql_" + System.nanoTime());
        cfg.clusterSettings().addHostToSeed("localhost", 27017);
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        Morphium morphium = new Morphium(cfg);

        try {
            DocRepo repo = new DocRepo(morphium);
            morphium.store(new Doc("j1", "PENDING", 1, 1L, true, Status.ACTIVE, T0.minusSeconds(86400)));
            morphium.store(new Doc("j2", "alpha", 2, 2L, false, Status.PENDING, T0));
            morphium.store(new Doc("j3", "2", 3, 30000000000L, true, Status.PENDING, T0.plusSeconds(86400)));
            morphium.store(new Doc("j4", "true", 4, 4L, false, Status.DONE, T0.plusSeconds(2 * 86400)));
            morphium.store(new Doc("j5", null, 5, 5L, true, null, null));

            List<Probe> probes = probes();
            List<String> lines = new ArrayList<>();

            for (Probe p : probes) {
                lines.add(p.text() + "\t" + render(p.args()) + "\t" + answer(repo, p));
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
        } finally {
            morphium.close();
        }
    }
}
