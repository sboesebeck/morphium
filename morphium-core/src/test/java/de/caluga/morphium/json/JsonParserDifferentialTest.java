package de.caluga.morphium.json;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.json.simple.JSONValue;
import org.json.simple.parser.ContainerFactory;
import org.json.simple.parser.JSONParser;
import org.json.simple.parser.ParseException;
import org.junit.jupiter.api.Test;

/**
 * {@link JsonParser} accepts and refuses the same texts as json-simple 1.1.1 and reads the same values: valid, damaged, truncated and random texts, with a fixed
 * seed. For a longer run: {@code -Djson.differential.texts=20000000 -Djson.differential.seed=2}.
 */
public class JsonParserDifferentialTest {
    private static final ContainerFactory ORDERED = new ContainerFactory() {
        @Override
        public Map<?, ?> createObjectContainer() {
            return new LinkedHashMap<>();
        }

        @Override
        public List<?> creatArrayContainer() {
            return new ArrayList<>();
        }
    };

    private static final String[] PIECES = {
        "{", "}", "[", "]", ",", ":", "\"", "\\", "/", " ", "\n", "\r", "\t", "\f", "\u000B", "\u0085", "\u2028", "\u2029", "\uFEFF", "\u0000", "\u001F", "\u007F",
        "0", "1", "9", "-", "+", ".", "e", "E", "true", "false", "null", "tru", "n", "f", "t", "a", "u", "b", "r", "\\u", "\\u00e4", "\\ud800", "\\\"", "'", "NaN",
        "Infinity", "99999999999999999999", "9223372036854775807", "-9223372036854775808", "1e400", "01", "\u00e4", "\u20ac", "\ud83d\ude00", "\ud800", "x", "/*"
    };

    private record Outcome(String kind, Object value) {
    }

    private static Outcome jsonSimple(String text) {
        try {
            return new Outcome("value", new JSONParser().parse(text, ORDERED));
        } catch (NumberFormatException e) {
            return new Outcome("number", null);
        } catch (ParseException | Error e) {
            // json-simple's lexer throws an Error for the line separators it does not know
            return new Outcome("refused", null);
        }
    }

    private static Outcome ours(String text) {
        try {
            return new Outcome("value", JsonParser.parse(text));
        } catch (NumberFormatException e) {
            return new Outcome("number", null);
        } catch (JsonParseException e) {
            return new Outcome("refused", null);
        }
    }

    /** equal values, equal classes of the scalars and equal order of the keys */
    private static boolean same(Object a, Object b) {
        if (a instanceof Map<?, ?> m) {
            if (!(b instanceof Map<?, ?> n) || !new ArrayList<>(m.keySet()).equals(new ArrayList<>(n.keySet()))) {
                return false;
            }

            return m.keySet().stream().allMatch(k -> same(m.get(k), n.get(k)));
        }

        if (a instanceof List<?> l) {
            if (!(b instanceof List<?> o) || l.size() != o.size()) {
                return false;
            }

            for (int i = 0; i < l.size(); i++) {
                if (!same(l.get(i), o.get(i))) {
                    return false;
                }
            }

            return true;
        }

        return a == null ? b == null : b != null && a.getClass() == b.getClass() && a.equals(b);
    }

    private static void check(String text) {
        Outcome expected = jsonSimple(text);
        Outcome actual = ours(text);

        if (!expected.kind().equals(actual.kind()) || !same(expected.value(), actual.value())) {
            throw new AssertionError("differs for " + escape(text) + ": json-simple " + expected + ", ours " + actual);
        }
    }

    /** the same text in pieces of a few characters, as from a stream */
    private static void checkStreaming(String text, Random random) throws IOException {
        Reader pieces = new StringReader(text) {
            @Override
            public int read(char[] buffer, int off, int len) throws IOException {
                return super.read(buffer, off, Math.min(len, 1 + random.nextInt(7)));
            }
        };
        Outcome expected = jsonSimple(text);
        Outcome actual;

        try {
            actual = new Outcome("value", JsonParser.parseDump(pieces));
        } catch (JsonParseException e) {
            actual = new Outcome("refused", null);
        }

        // a dump reads a whole number beyond a long, where json-simple gave up
        if (!expected.kind().equals("number") && (!expected.kind().equals(actual.kind()) || !same(expected.value(), actual.value()))) {
            throw new AssertionError("differs in pieces for " + escape(text) + ": json-simple " + expected + ", ours " + actual);
        }
    }

    private static String escape(String text) {
        StringBuilder out = new StringBuilder("\"");

        for (char c : text.toCharArray()) {
            out.append(c >= ' ' && c < 127 ? String.valueOf(c) : String.format("<%04x>", (int) c));
        }

        return out.append('"').toString();
    }

    private static String pick(Random r, String... from) {
        return from[r.nextInt(from.length)];
    }

    private static void space(Random r, StringBuilder out) {
        while (r.nextInt(5) == 0) {
            out.append(pick(r, " ", "\n", "\r", "\t"));
        }
    }

    private static void string(Random r, StringBuilder out) {
        out.append('"');

        for (int i = r.nextInt(8); i > 0; i--) {
            out.append(pick(r, "a", "b", "key", " ", "\u00e4", "\ud83d\ude00", "\\n", "\\\\", "\\\"", "\\/", "\\b", "\\f", "\\r", "\\t", "\\u0041", "\\uD834",
                            "\\q", "\\u12", "{", "]", ",", ":", "\n", "\u0001", "$date", "class_name"));
        }

        out.append('"');
    }

    private static void value(Random r, StringBuilder out, int depth) {
        space(r, out);

        switch (r.nextInt(depth > 4 ? 6 : 10)) {
            case 0 -> string(r, out);
            case 1 -> out.append(r.nextInt(3) == 0 ? r.nextLong() : (long) r.nextInt(2000) - 1000);
            case 2 -> out.append(r.nextBoolean() ? String.valueOf(r.nextDouble() * Math.pow(10, r.nextInt(40) - 20))
                              : pick(r, "-0.0", "1e5", "1E+5", "2.5e-3", "-0", "007", "1e400", "-1e400", "4.9e-325"));
            case 3 -> out.append(pick(r, "true", "false", "null"));
            case 4 -> out.append(pick(r, "99999999999999999999", "-9223372036854775809", "9223372036854775807"));
            case 5 -> string(r, out);
            case 6, 7 -> {
                out.append('[');

                for (int i = r.nextInt(5); i > 0; i--) {
                    value(r, out, depth + 1);
                    out.append(pick(r, ",", ",", ",", "", " ", ",,"));
                }

                out.append(']');
            }
            default -> {
                out.append('{');

                for (int i = r.nextInt(5); i > 0; i--) {
                    space(r, out);

                    if (r.nextBoolean()) {
                        string(r, out);
                    } else {
                        out.append('"').append(pick(r, "a", "b", "c")).append('"');
                    }

                    space(r, out);
                    out.append(pick(r, ":", ":", ":", "", "::", " "));
                    value(r, out, depth + 1);
                    out.append(pick(r, ",", ",", ",", "", ",,"));
                }

                out.append('}');
            }
        }

        space(r, out);
    }

    private static String damage(Random r, String text) {
        StringBuilder out = new StringBuilder(text);

        for (int i = 1 + r.nextInt(3); i > 0; i--) {
            int at = r.nextInt(out.length() + 1);

            switch (r.nextInt(5)) {
                case 0 -> out.setLength(at);
                case 1 -> out.insert(at, pick(r, PIECES));
                case 2 -> {
                    if (at < out.length()) {
                        out.deleteCharAt(at);
                    }
                }
                case 3 -> {
                    if (at < out.length()) {
                        out.replace(at, at + 1, pick(r, PIECES));
                    }
                }
                default -> out.append(pick(r, PIECES)).append(r.nextBoolean() ? pick(r, PIECES) : "");
            }
        }

        return out.toString();
    }

    private static String soup(Random r) {
        StringBuilder out = new StringBuilder();

        for (int i = r.nextInt(12); i > 0; i--) {
            out.append(pick(r, PIECES));
        }

        return out.toString();
    }

    @Test
    void sameAsJsonSimpleForRandomTexts() throws IOException {
        long texts = Long.getLong("json.differential.texts", 200_000L);
        Random r = new Random(Long.getLong("json.differential.seed", 553L));
        long accepted = 0;

        for (long i = 0; i < texts; i++) {
            StringBuilder valid = new StringBuilder();
            value(r, valid, 0);
            String text = switch ((int) (i % 4)) {
                case 0 -> valid.toString();
                case 1 -> damage(r, valid.toString());
                case 2 -> valid.substring(0, r.nextInt(valid.length() + 1));
                default -> soup(r);
            };
            check(text);

            if (i % 16 < 4) {
                checkStreaming(text, r);
            }

            if (jsonSimple(text).kind().equals("value")) {
                accepted++;
            }
        }

        System.out.println("differential: " + texts + " texts, " + accepted + " accepted, " + (texts - accepted) + " refused");
        assertThat(accepted).isBetween(texts / 4, texts * 3 / 4);
    }

    @Test
    void sameAsJsonSimpleForEveryCharacter() {
        for (int i = 0; i <= 0xFFFF; i++) {
            char c = (char) i;

            for (String text : new String[] {"" + c, "[1" + c + "2]", "1" + c, "\"" + c + "\"", "\"\\" + c + "\"", "\"\\u00" + c + "1\"", "[-" + c + "]", "1." + c,
                                             "1e" + c, "{}\"" + c, "tru" + c
                                            }) {
                check(text);
            }
        }
    }

    /** every text of up to five of these pieces */
    @Test
    void sameAsJsonSimpleForEveryShortText() {
        String[] small = {"{", "}", "[", "]", ",", ":", "\"", "\\", "1", "-", ".", "e", "+", "true", "u", "a", " "};
        long count = 0;

        for (int length = 0; length <= 5; length++) {
            long combinations = (long) Math.pow(small.length, length);

            for (long n = 0; n < combinations; n++) {
                StringBuilder text = new StringBuilder();
                long rest = n;

                for (int i = 0; i < length; i++) {
                    text.append(small[(int) (rest % small.length)]);
                    rest /= small.length;
                }

                check(text.toString());
                count++;
            }
        }

        assertThat(count).isGreaterThan(1_500_000);
    }

    @Test
    void toStringOfParsedContainersIsTheJsonThatJsonSimpleWrote() throws ParseException {
        // one key per object: json-simple's JSONObject is a HashMap, its order is another one
        String text = "[\"a/b\\\\c\\\"d\\u0001\\u007f\\u2028\\b\\f\\n\\r\\t\",1,-2.5,1e400,true,null,{\"k/\":[{}]},[]]";
        Object expected = new JSONParser().parse(text);

        assertThat(JsonParser.parse(text).toString()).isEqualTo(JSONValue.toJSONString(expected)).isEqualTo(expected.toString());
    }
}
