package de.caluga.morphium.json;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.math.BigInteger;
import java.nio.charset.MalformedInputException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/** What {@link JsonParser} does beyond being like json-simple, see {@link JsonParserDifferentialTest}. */
public class JsonParserTest {
    private static final String SECRET = "s3cretPassw0rd";

    private static String nested(int depth, String open, String close) {
        return open.repeat(depth) + close.repeat(depth);
    }

    @Test
    void nestingIsLimitedWithoutAStackOverflow() {
        int max = JsonParser.MAX_DEPTH;
        assertThat(JsonParser.parse(nested(max, "[", "]"))).isInstanceOf(List.class);
        assertThatThrownBy(() -> JsonParser.parse(nested(max + 1, "[", "]"))).isInstanceOf(JsonParseException.class).hasMessageContaining("nested deeper");
        assertThatThrownBy(() -> JsonParser.parse("{\"a\":".repeat(1_000_000))).isInstanceOf(JsonParseException.class).hasMessageContaining("nested deeper");
        assertThatThrownBy(() -> JsonParser.parse("[".repeat(1_000_000))).isInstanceOf(JsonParseException.class).hasMessageContaining("nested deeper");
    }

    @Test
    void refusalsNameThePositionAndNeverTheContent() {
        for (String text : List.of("{\"password\":\"" + SECRET + "\" " + SECRET + "}", "{\"" + SECRET + "\"}", "[\"" + SECRET + "\"] \"" + SECRET + "\"",
                                   "{\"a\":{\"" + SECRET + "\",1}}", "[123456789012345678901234567890]")) {
            assertThatThrownBy(() -> JsonParser.parse(text)).satisfies(e -> {
                assertThat(e.toString()).doesNotContain(SECRET).doesNotContain("1234567890").contains("position");
                assertThat(e.getCause()).isNull();
            });
        }

        assertThatThrownBy(() -> JsonParser.parse("[1, x]")).isInstanceOfSatisfying(JsonParseException.class, e -> assertThat(e.getPosition()).isEqualTo(4));
    }

    @Test
    void wholeNumbersBeyondALong() throws IOException {
        assertThatThrownBy(() -> JsonParser.parse("[99999999999999999999]")).isExactlyInstanceOf(NumberFormatException.class);
        assertThat(JsonParser.parseDump(new StringReader("[99999999999999999999,-99999999999999999999,5]")))
            .isEqualTo(List.of(new BigInteger("99999999999999999999"), new BigInteger("-99999999999999999999"), 5L));
    }

    @Test
    void aDumpHasPlainContainers() throws IOException {
        Object parsed = JsonParser.parseDump(new StringReader("{\"a\":[]}"));
        assertThat(parsed.getClass()).isEqualTo(LinkedHashMap.class);
        assertThat(((Map<?, ?>) parsed).get("a").getClass()).isEqualTo(java.util.ArrayList.class);
    }

    /** from the top level "format" 2 on, a bare whole number is an Integer where it fits, and digits followed by e0 are a Long */
    @Test
    void aTypedDumpTellsIntegerFromLong() throws IOException {
        Map<?, ?> parsed = (Map<?, ?>) JsonParser.parseDump(new StringReader("{\"_id\":5,\"format\":2,\"data\":[5,-7,2147483648,5e0,-7e0,"
            + "5e00,5E0,5e+0,5.0e0,5e1,99999999999999999999]}"));

        assertThat(parsed.get("_id")).isEqualTo(5L);
        assertThat(parsed.get("data")).isEqualTo(List.of(5, -7, 2147483648L, 5L, -7L, 5.0, 5.0, 5.0, 5.0, 50.0, new BigInteger("99999999999999999999")));
    }

    @Test
    void numbersOfOtherTextsAreReadAsBefore() throws IOException {
        List<Object> asBefore = List.of(5L, 5.0);

        for (String head : List.of("", "\"format\":1,", "\"format\":\"2\",", "\"sub\":{\"format\":2},")) {
            Map<?, ?> parsed = (Map<?, ?>) JsonParser.parseDump(new StringReader("{" + head + "\"data\":[5,5e0]}"));
            assertThat(parsed.get("data")).as(head).isEqualTo(asBefore);
        }

        assertThat(((Map<?, ?>) JsonParser.parse("{\"format\":2,\"data\":[5,5e0]}")).get("data")).isEqualTo(asBefore);
        assertThat(((Map<?, ?>) JsonParser.parseStrict("{\"format\":2,\"data\":[5,5e0]}")).get("data")).isEqualTo(asBefore);
    }

    @Test
    void whatTheReaderThrowsComesThroughUnchanged() {
        MalformedInputException broken = new MalformedInputException(1);
        Reader reader = new Reader() {
            private boolean first = true;

            @Override
            public int read(char[] buffer, int off, int len) throws IOException {
                if (first) {
                    first = false;
                    buffer[off] = '[';
                    return 1;
                }

                throw broken;
            }

            @Override
            public void close() {
            }
        };

        assertThatThrownBy(() -> JsonParser.parseDump(reader)).isSameAs(broken);
    }

    /** strings and numbers longer than the buffer of the parser */
    @Test
    void longTokens() throws IOException {
        String s = "x".repeat(100_000);
        String digits = "1".repeat(50_000);
        assertThat(JsonParser.parse("[\"" + s + "\",\"" + s + "\\n" + s + "\",0." + digits + "]"))
            .isEqualTo(List.of(s, s + "\n" + s, Double.valueOf("0." + digits)));
    }
}
