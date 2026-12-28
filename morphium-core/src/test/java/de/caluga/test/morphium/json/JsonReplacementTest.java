package de.caluga.test.morphium.json;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.ObjectMapperImpl;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.objectmapping.EncryptedValues;

/** The places that read JSON, after json-simple was replaced (#553). */
@Tag("inmemory")
public class JsonReplacementTest {
    private static final String SECRET = "s3cretPassw0rd";

    public static class Holder {
        public BigInteger big;
        public Object any;
    }

    /** written by the released 6.3.13 with dumpToFile; 6.3.13 itself cannot restore it because of the number beyond a long */
    @Test
    void aDumpOf6313IsRestored(@TempDir Path tmp) throws Exception {
        File dump = tmp.resolve("fix.morphium.gz").toFile();

        try (InputStream in = getClass().getResourceAsStream("/dump/dump-6.3.13.morphium.gz")) {
            Files.copy(in, dump.toPath());
        }

        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();

        try {
            drv.restoreFromFile(dump);
            List<Map<String, Object>> docs = drv.getDatabase("fix").get("coll");
            assertThat(docs).hasSize(2);
            Map<String, Object> doc = docs.get(0);
            assertThat(doc.keySet()).containsExactly("_id", "z", "a", "int", "long", "double", "nan", "big", "bool", "nil", "date", "bytes", "pattern",
                "decimal", "huge", "list", "sub");
            assertThat(doc.get("_id")).hasToString("507f1f77bcf86cd799439011");
            assertThat(doc.get("a")).isEqualTo("q\"uote \\ / \b\f\n\r\t \u0001 \u00e4 \u20ac \ud83d\ude00 \u2028");
            assertThat(doc.get("int")).isEqualTo(5L);
            assertThat(doc.get("long")).isEqualTo(5000000000L);
            assertThat(doc.get("double")).isEqualTo(1.5);
            assertThat(doc.get("big")).isEqualTo(1.0E300);
            assertThat(doc.get("decimal")).isEqualTo(12.5);
            assertThat(doc.get("huge")).isEqualTo(new BigInteger("123456789012345678901234567890"));
            assertThat(doc.get("nil")).isNull();
            assertThat(doc.get("date")).isEqualTo(new Date(1700000000123L));
            assertThat((byte[]) doc.get("bytes")).containsExactly(1, 2, -3);
            assertThat((Pattern) doc.get("pattern")).satisfies(p -> {
                assertThat(p.pattern()).isEqualTo("a.b");
                assertThat(p.flags()).isEqualTo(Pattern.CASE_INSENSITIVE);
            });
            assertThat((List<?>) doc.get("list")).isEqualTo(Arrays.asList(1L, null, "x", List.of(), Map.of()));
            assertThat(doc.get("sub")).isEqualTo(Map.of("y", 1L, "x", Map.of("deep", List.of(List.of(1L)))));
        } finally {
            drv.close();
        }
    }

    @Test
    void aBrokenDumpIsRefusedWithThePositionAndWithoutItsContent() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        try (GZIPOutputStream out = new GZIPOutputStream(bytes)) {
            out.write(("{\"db\":\"x\",\"data\":{\"coll\":[{\"password\":\"" + SECRET + "\" ???").getBytes(StandardCharsets.UTF_8));
        }

        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();

        try {
            assertThatThrownBy(() -> drv.restore(new ByteArrayInputStream(bytes.toByteArray()))).satisfies(e -> {
                for (Throwable c = e; c != null; c = c.getCause()) {
                    assertThat(c.toString()).doesNotContain(SECRET).doesNotContain("password");
                }

                assertThat(e.getMessage()).contains("position");
            });
        } finally {
            drv.close();
        }
    }

    @Test
    void theMapperRefusesBrokenJsonWithoutQuotingIt() {
        ObjectMapperImpl mapper = new ObjectMapperImpl();

        for (String text : List.of("{\"any\":\"" + SECRET + "\" \"" + SECRET + "\"}", "{\"any\":123456789012345678901234567890}")) {
            assertThatThrownBy(() -> mapper.deserialize(Holder.class, text)).satisfies(e -> {
                for (Throwable c = e; c != null; c = c.getCause()) {
                    assertThat(c.toString()).doesNotContain(SECRET).doesNotContain("1234567890");
                }

                assertThat(e.getMessage()).contains("position");
            });
        }
    }

    /** as with json-simple: the number cannot be read, the reader gets the text */
    @Test
    void anEncryptedNumberBeyondALongStaysText() throws Exception {
        String text = "123456789012345678901234567890";

        for (String field : List.of("big", "any")) {
            Object read = EncryptedValues.decode(new AnnotationAndReflectionHelper(true), Holder.class.getField(field), text);
            assertThat(read).isEqualTo(text);
        }

        assertThat(EncryptedValues.decode(new AnnotationAndReflectionHelper(true), Holder.class.getField("any"), "[" + text + "]")).isEqualTo("[" + text + "]");
    }
}
