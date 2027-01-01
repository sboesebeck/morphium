package de.caluga.morphium.json;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads JSON the way json-simple 1.1.1 did, which Morphium used up to 6.x: data written then has to be read the same way now, and a text that was no JSON then
 * must not become one, because an encrypted String is told from an encrypted document by it. So more than the JSON standard is accepted: commas and colons may
 * be missing or repeated ({@code [,1,,2]}, {@code {"a" 1}}), numbers may have leading zeros, a backslash before an unknown character stays a backslash, control
 * characters may be part of a string, and whatever follows the value may start a string that never ends. The last of two equal keys wins. Whole numbers are
 * {@code Long}, other numbers {@code Double}, the keys of an object keep their order.
 *
 * <p>Differences to json-simple: a text nested deeper than {@link #MAX_DEPTH} is refused, the message of a refusal never quotes the text, and a vertical tab,
 * form feed or Unicode line separator between two tokens is a {@link JsonParseException} like any other unexpected character (json-simple threw an
 * {@code Error}). A {@link #parseDump dump} may hold whole numbers beyond a long.
 *
 * <p>The text is read in pieces and the parser does not recurse.
 */
public final class JsonParser {
    /**
     * Objects and arrays may be nested this deep. Stored documents are limited to 180 levels, but 6.x had no limit, so a dump it wrote can hold deeper ones.
     * The limit protects the recursive code that reads the result.
     */
    public static final int MAX_DEPTH = 1000;

    private static final int BUFFER = 8192;

    private enum Token {
        VALUE, LEFT_BRACE, RIGHT_BRACE, LEFT_SQUARE, RIGHT_SQUARE, COMMA, COLON, END
    }

    private final Reader in;
    private final boolean dump;
    private char[] buffer = new char[BUFFER];
    private int pos;
    private int limit;
    private boolean eof;
    /** number of characters that have left the buffer */
    private long dropped;
    private long tokenStart;
    private Object value;
    private final StringBuilder text = new StringBuilder();
    private boolean strict;
    private Token previous;
    /** set by the top level "format" of a dump (#714): a whole number is an Integer or a Long as the store held it */
    private boolean typedNumbers;

    private JsonParser(Reader in, boolean dump) {
        this.in = in;
        this.dump = dump;
    }

    /**
     * @return a {@code Map}, a {@code List}, a {@code String}, a {@code Long}, a {@code Double}, a {@code Boolean} or {@code null}. The {@code toString()} of
     *         maps and lists is JSON.
     * @throws JsonParseException if the text is no JSON
     * @throws NumberFormatException for a whole number that does not fit into a long
     */
    public static Object parse(String json) {
        try {
            return new JsonParser(new StringReader(json), false).read();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * JSON by the grammar, as {@code $convert} of MongoDB reads it: {@link #parse} accepts a missing or surplus comma or colon. Maps and lists are plain
     * {@code LinkedHashMap}s and {@code ArrayList}s, and a whole number beyond a long is a {@code BigInteger}.
     *
     * @throws JsonParseException if the text is no JSON
     */
    public static Object parseStrict(String json) {
        JsonParser parser = new JsonParser(new StringReader(json), true);
        parser.strict = true;

        try {
            return parser.read();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Reads a dump of the InMemoryDriver: plain {@code LinkedHashMap}s and {@code ArrayList}s, and a whole number beyond a long is a {@code BigInteger}.
     * After a top level {@code "format"} of 2 or more, a whole number that fits an int is an {@code Integer}, and digits followed by {@code e0} are a
     * {@code Long}. The reader is not closed.
     *
     * @throws IOException whatever the reader throws, unchanged
     * @throws JsonParseException if the text is no JSON
     */
    public static Object parseDump(Reader in) throws IOException {
        return new JsonParser(in, true).read();
    }

    @SuppressWarnings("unchecked")
    private Object read() throws IOException {
        Token token = next();
        Object root;

        if (token == Token.VALUE) {
            root = value;
        } else if (token == Token.LEFT_BRACE) {
            root = newMap();
        } else if (token == Token.LEFT_SQUARE) {
            root = newList();
        } else {
            throw unexpected(token);
        }

        if (token != Token.VALUE) {
            readContainers(root);
        }

        token = next();

        if (token != Token.END) {
            throw unexpected(token);
        }

        return root;
    }

    /** fills the container and everything inside of it */
    @SuppressWarnings("unchecked")
    private void readContainers(Object root) throws IOException {
        ArrayList<Object> parents = new ArrayList<>();
        Object current = root;
        // the key that waits for its value
        String key = null;

        while (true) {
            Token token = next();
            Object child = null;

            if (strict) {
                checkOrder(token);
            }

            if (current instanceof List<?>) {
                switch (token) {
                    case COMMA -> {
                    }
                    case VALUE -> ((List<Object>) current).add(value);
                    case LEFT_BRACE, LEFT_SQUARE -> {
                        child = token == Token.LEFT_BRACE ? newMap() : newList();
                        ((List<Object>) current).add(child);
                    }
                    case RIGHT_SQUARE -> {
                        if (parents.isEmpty()) {
                            return;
                        }

                        current = parents.remove(parents.size() - 1);
                    }
                    default -> throw unexpected(token);
                }
            } else if (key == null) {
                switch (token) {
                    case COMMA -> {
                    }
                    case VALUE -> {
                        if (!(value instanceof String s)) {
                            throw unexpected(token);
                        }

                        key = s;
                    }
                    case RIGHT_BRACE -> {
                        if (parents.isEmpty()) {
                            return;
                        }

                        current = parents.remove(parents.size() - 1);
                    }
                    default -> throw unexpected(token);
                }
            } else {
                switch (token) {
                    case COLON -> {
                    }
                    case VALUE -> {
                        ((Map<String, Object>) current).put(key, value);

                        if (dump && !strict && parents.isEmpty() && "format".equals(key) && value instanceof Long format && format >= 2) {
                            typedNumbers = true;
                        }

                        key = null;
                    }
                    case LEFT_BRACE, LEFT_SQUARE -> {
                        child = token == Token.LEFT_BRACE ? newMap() : newList();
                        ((Map<String, Object>) current).put(key, child);
                        key = null;
                    }
                    default -> throw unexpected(token);
                }
            }

            if (child != null) {
                if (parents.size() + 2 > MAX_DEPTH) {
                    throw new JsonParseException("JSON is nested deeper than " + MAX_DEPTH + " levels", tokenStart);
                }

                parents.add(current);
                current = child;
            }
        }
    }

    /** a comma stands between two values, a value or container follows an opening, a comma or a colon */
    private void checkOrder(Token token) {
        boolean wantsValue = previous == null || previous == Token.LEFT_BRACE || previous == Token.LEFT_SQUARE;
        boolean separated = previous == Token.COMMA || previous == Token.COLON;
        boolean valid = switch (token) {
            case VALUE, LEFT_BRACE, LEFT_SQUARE -> wantsValue || separated;
            case COMMA, COLON -> !wantsValue && !separated;
            case RIGHT_BRACE, RIGHT_SQUARE -> !separated;
            case END -> true;
        };

        if (!valid) {
            throw unexpected(token);
        }

        previous = token;
    }

    private Map<String, Object> newMap() {
        return dump ? new LinkedHashMap<>() : new JsonMap();
    }

    private List<Object> newList() {
        return dump ? new ArrayList<>() : new JsonList();
    }

    private JsonParseException unexpected(Token token) {
        return new JsonParseException(token == Token.END ? "Unexpected end of JSON" : "Unexpected token " + token, tokenStart);
    }

    /**
     * Makes sure that {@code count} characters from {@code pos} on are in the buffer, as far as the text has that many. Never drops anything from
     * {@code pos} on.
     */
    private boolean available(int count) throws IOException {
        while (limit - pos < count && !eof) {
            if (pos > 0) {
                System.arraycopy(buffer, pos, buffer, 0, limit - pos);
                dropped += pos;
                limit -= pos;
                pos = 0;
            }

            if (limit == buffer.length) {
                buffer = java.util.Arrays.copyOf(buffer, buffer.length * 2);
            }

            int read = in.read(buffer, limit, buffer.length - limit);

            if (read < 0) {
                eof = true;
            } else {
                limit += read;
            }
        }

        return limit - pos >= count;
    }

    /** the character {@code offset} places ahead, or -1 at the end */
    private int peek(int offset) throws IOException {
        if (pos + offset < limit) {
            return buffer[pos + offset];
        }

        return available(offset + 1) ? buffer[pos + offset] : -1;
    }

    private Token next() throws IOException {
        int c = peek(0);

        while (c == ' ' || c == '\n' || c == '\t' || c == '\r') {
            pos++;
            c = peek(0);
        }

        tokenStart = dropped + pos;

        if (c < 0) {
            return Token.END;
        }

        switch (c) {
            case '{':
                pos++;
                return Token.LEFT_BRACE;
            case '}':
                pos++;
                return Token.RIGHT_BRACE;
            case '[':
                pos++;
                return Token.LEFT_SQUARE;
            case ']':
                pos++;
                return Token.RIGHT_SQUARE;
            case ',':
                pos++;
                return Token.COMMA;
            case ':':
                pos++;
                return Token.COLON;
            case '"':
                pos++;
                return string();
            case 't':
                return word("true", Boolean.TRUE);
            case 'f':
                return word("false", Boolean.FALSE);
            case 'n':
                return word("null", null);
            default:
                if (isDigit(c) || (c == '-' && isDigit(peek(1)))) {
                    return number();
                }

                throw unexpectedCharacter();
        }
    }

    private JsonParseException unexpectedCharacter() {
        return new JsonParseException("Unexpected character in JSON", tokenStart);
    }

    private Token word(String word, Object result) throws IOException {
        for (int i = 0; i < word.length(); i++) {
            if (peek(i) != word.charAt(i)) {
                throw unexpectedCharacter();
            }
        }

        pos += word.length();
        value = result;
        return Token.VALUE;
    }

    private static boolean isDigit(int c) {
        return c >= '0' && c <= '9';
    }

    private int digits(int from) throws IOException {
        while (isDigit(peek(from))) {
            from++;
        }

        return from;
    }

    private Token number() throws IOException {
        int sign = peek(0) == '-' ? 1 : 0;

        // JSON has no leading zeros; the dumps and the lenient parse() keep reading them
        if (strict && peek(sign) == '0' && isDigit(peek(sign + 1))) {
            throw unexpectedCharacter();
        }

        // offsets from pos, which stays at the start of the number
        int end = digits(1);
        boolean fraction = false;

        if (peek(end) == '.' && isDigit(peek(end + 1))) {
            end = digits(end + 2);
            fraction = true;
        }

        // exactly "e0": how a dump writes a Long that fits an int. No JSON writer of Java produces it for a Double
        boolean longMarked = typedNumbers && !fraction && peek(end) == 'e' && peek(end + 1) == '0' && !isDigit(peek(end + 2));

        if (!longMarked && (peek(end) == 'e' || peek(end) == 'E')) {
            int exponent = end + 1;

            if (peek(exponent) == '+' || peek(exponent) == '-') {
                exponent++;
            }

            if (isDigit(peek(exponent))) {
                end = digits(exponent + 1);
                fraction = true;
            }
        }

        String number = new String(buffer, pos, end);
        pos += longMarked ? end + 2 : end;

        if (fraction) {
            value = Double.valueOf(number);
        } else {
            try {
                long whole = Long.parseLong(number);

                if (typedNumbers && !longMarked && whole == (int) whole) {
                    value = (int) whole;
                } else {
                    value = whole;
                }
            } catch (NumberFormatException e) {
                if (!dump) {
                    throw new NumberFormatException("Whole number beyond a long at position " + tokenStart);
                }

                value = new BigInteger(number);
            }
        }

        return Token.VALUE;
    }

    /** reads the rest of a string. One that never ends counts as the end of the text */
    private Token string() throws IOException {
        text.setLength(0);

        while (true) {
            if (pos == limit && !available(1)) {
                return Token.END;
            }

            int i = pos;

            while (i < limit && buffer[i] != '"' && buffer[i] != '\\') {
                i++;
            }

            if (i < limit && buffer[i] == '"' && text.length() == 0) {
                value = new String(buffer, pos, i - pos);
                pos = i + 1;
                return Token.VALUE;
            }

            text.append(buffer, pos, i - pos);
            pos = i;

            if (i == limit) {
                continue;
            }

            if (buffer[pos] == '"') {
                pos++;
                value = text.toString();
                return Token.VALUE;
            }

            escape();
        }
    }

    /** {@code pos} is at a backslash. An unknown escape keeps the backslash, what follows is read as usual */
    private void escape() throws IOException {
        int c = peek(1);
        int length = 2;
        char result;

        switch (c) {
            case '"' -> result = '"';
            case '\\' -> result = '\\';
            case '/' -> result = '/';
            case 'b' -> result = '\b';
            case 'f' -> result = '\f';
            case 'n' -> result = '\n';
            case 'r' -> result = '\r';
            case 't' -> result = '\t';
            case 'u' -> {
                int code = 0;

                for (int i = 2; i < 6 && code >= 0; i++) {
                    int digit = hex(peek(i));
                    code = digit < 0 ? -1 : code * 16 + digit;
                }

                if (code < 0) {
                    result = '\\';
                    length = 1;
                } else {
                    result = (char) code;
                    length = 6;
                }
            }
            default -> {
                result = '\\';
                length = 1;
            }
        }

        text.append(result);
        pos += length;
    }

    private static int hex(int c) {
        if (isDigit(c)) {
            return c - '0';
        }

        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }

        return c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1;
    }
}
