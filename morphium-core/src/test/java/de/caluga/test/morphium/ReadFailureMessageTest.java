package de.caluga.test.morphium;

import de.caluga.morphium.objectmapping.MorphiumObjectMapper;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.test.mongo.suite.inmem.MorphiumInMemTestBase;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * MOR-186: a failure of deserialize that is caused by one field names the entity class, the field and the stored type, and no message, cause or stack trace names the
 * value.
 */
@Tag("inmemory")
public class ReadFailureMessageTest extends MorphiumInMemTestBase {
    /** a String that no reader can convert; the digits are a number that no short and no int can hold */
    private static final String MARKER = "zzMARKERzz";
    private static final long NUMBER = 987654321987L;

    public enum Color {
        RED
    }

    @Embedded
    public static class Inner {
        public short small;
        public Color color;
    }

    @Entity
    public static class Doc {
        @Id
        public MorphiumId id;
        public int number;
        public short small;
        public char letter;
        public Color color;
        public LocalDate day;
        public BigDecimal amount;
        public Inner inner;
        public List<Integer> numbers;
        public List<Short> shorts;
        public List<LocalDate> days;
        public List<Color> colors;
        public Map<String, Integer> byName;
        public Map<String, LocalDate> dayByName;
        public List<Inner> inners;
        @Encrypted(keyName = "k")
        public String secret;
        @Reference
        public List<Doc> others;
    }

    @Entity
    public static class IdDoc {
        @Id
        public int id;
    }

    @Entity
    public record Rec(@Id MorphiumId id, int number, short small) {
    }

    @Test
    public void everyStoredFormThatCannotBeReadNamesTheFieldAndNotTheValue() {
        byte[] key = "1234567890abcdef".getBytes();
        morphium.getEncryptionKeyProvider().setEncryptionKey("k", key);
        morphium.getEncryptionKeyProvider().setDecryptionKey("k", key);
        Map<String, Object> forms = new LinkedHashMap<>();
        forms.put("number", NUMBER);
        forms.put("small", NUMBER);
        forms.put("small ", MARKER);
        forms.put("letter", NUMBER);
        forms.put("color", MARKER);
        forms.put("color ", NUMBER);
        forms.put("color  ", Map.of("name", MARKER));
        forms.put("color   ", List.of(MARKER));
        forms.put("day", MARKER);
        forms.put("day ", Map.of("value", MARKER));
        forms.put("amount", MARKER);
        forms.put("inner", Map.of("small", NUMBER));
        forms.put("inner ", Map.of("color", MARKER));
        forms.put("inner  ", MARKER);
        forms.put("numbers", List.of(NUMBER));
        forms.put("numbers ", MARKER);
        forms.put("shorts", List.of(MARKER));
        forms.put("shorts ", List.of(NUMBER));
        forms.put("days", List.of(Map.of("value", MARKER)));
        forms.put("days ", List.of(MARKER));
        forms.put("colors", List.of(MARKER));
        forms.put("by_name", Map.of("a", NUMBER));
        forms.put("day_by_name", Map.of("a", MARKER));
        forms.put("inners", List.of(Map.of("color", MARKER)));
        forms.put("secret", MARKER);
        forms.put("secret ", Map.of("a", MARKER));
        forms.put("secret  ", "bm8gY2lwaGVyIHRleHQgenpNQVJLRVJ6eg==");
        forms.put("others", Map.of("_id", MARKER));
        forms.put("others ", List.of(Map.of("_id", MARKER, "class_name", MARKER)));

        List<String> problems = new ArrayList<>();

        for (Map.Entry<String, Object> form : forms.entrySet()) {
            String field = form.getKey().trim();
            check(problems, Doc.class, field, Map.of(field, form.getValue()));
        }

        check(problems, IdDoc.class, "id", Map.of("_id", MARKER));
        check(problems, IdDoc.class, "id", Map.of("_id", NUMBER));
        check(problems, Rec.class, "number", Map.of("number", NUMBER));
        check(problems, Rec.class, "small", Map.of("small", MARKER));
        assertThat(problems).as(String.join("\n", problems)).isEmpty();
    }

    private void check(List<String> problems, Class<?> type, String field, Map<String, Object> document) {
        MorphiumObjectMapper mapper = morphium.getMapper();
        String name = type.getSimpleName() + "." + field + " = " + document;

        try {
            Object read = mapper.deserialize(type, new LinkedHashMap<>(document));

            // what reads is no failure (a reference stored in another form reads as null, say)
            if (read == null) {
                problems.add(name + ": null");
            }
        } catch (Exception e) {
            StringWriter trace = new StringWriter();
            e.printStackTrace(new PrintWriter(trace));
            String all = trace.toString();

            if (all.contains(MARKER) || all.contains(String.valueOf(NUMBER))) {
                problems.add(name + ": value in " + all);
            }

            String message = String.valueOf(e.getMessage());

            if (!message.contains(type.getName()) || !message.contains("'" + field + "'")) {
                problems.add(name + ": no field or class in " + message);
            }
        }
    }
}
