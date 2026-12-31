package de.caluga.morphium.data;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The literals of a JDQL query (MOR-082): string literals in single quotes with {@code ''} for a quote inside, lists such as {@code ('a', 'b', :p)} after {@code IN}, and
 * the qualified constant of an enum ({@code com.example.Kind.PRIME}). {@link JdqlParser} keeps an operand as written; this class tells what is inside.
 */
final class JdqlLiterals {

    private static final char MASK = '\u0001';
    private static final Pattern BARE_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final Pattern QUALIFIED_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)+");

    private static final Pattern NUMBER = Pattern.compile("([+-]?\\d+(?:\\.\\d+)?(?:[eE][+-]?\\d+)?)([dDfFlL]?)");

    private JdqlLiterals() {
    }

    /** whether the token is a numeric literal: {@code 5}, {@code -2.5}, {@code 1e3}, with the suffix {@code L} (long), {@code d} (double) or {@code f} (float) as in Java: {@code 0.0d}, {@code 7L} */
    static boolean isNumber(String token) {
        return NUMBER.matcher(token).matches();
    }

    /**
     * The value of a numeric literal: a {@code Double} for a fraction, an exponent or the suffix {@code d}, a {@code Float} for {@code f}, otherwise a {@code Long}.
     *
     * @throws IllegalArgumentException if the token is no number, or has the suffix {@code L} and a fraction
     */
    static Number number(String token) {
        Matcher m = NUMBER.matcher(token);

        if (!m.matches()) {
            throw new IllegalArgumentException("Not a number: " + token);
        }

        String digits = m.group(1);
        String suffix = m.group(2).toLowerCase(Locale.ROOT);
        boolean fraction = digits.contains(".") || digits.contains("e") || digits.contains("E");

        return switch (suffix) {
            case "d" -> Double.parseDouble(digits);
            case "f" -> Float.parseFloat(digits);
            case "l" -> {
                if (fraction) {
                    throw new IllegalArgumentException("A long literal has no fraction or exponent: " + token);
                }

                yield Long.parseLong(digits.startsWith("+") ? digits.substring(1) : digits);
            }
            default -> fraction ? (Number) Double.parseDouble(digits) : (Number) Long.parseLong(digits.startsWith("+") ? digits.substring(1) : digits);
        };
    }

    /**
     * {@link #number(String)} for a literal that is compared with or written to a field of the given type: without a suffix it takes that type for a {@code BigInteger},
     * {@code BigDecimal} or (fraction only) {@code Float} field. A suffix keeps its meaning.
     *
     * @param target the class of the value of the field, null if not known
     * @param exact  whether the value itself counts (equality, {@code IN}, a value to write), not just the order: then it has to fit an integer field
     * @throws IllegalArgumentException with the literal, if the field cannot hold it
     */
    static Number number(String token, Class<?> target, boolean exact) {
        Matcher m = NUMBER.matcher(token);

        if (!m.matches() || !m.group(2).isEmpty()) {
            return number(token);
        }

        String digits = m.group(1);

        if (digits.contains(".") || digits.contains("e") || digits.contains("E")) {
            if (target == java.math.BigDecimal.class) {
                return new java.math.BigDecimal(digits);
            }

            if (target == Float.class || target == float.class) {
                float f = Float.parseFloat(digits);

                if (Float.isInfinite(f)) {
                    throw doesNotFit(token, target);
                }

                return f;
            }

            return Double.parseDouble(digits);
        }

        java.math.BigInteger big = new java.math.BigInteger(digits);

        if (target == java.math.BigInteger.class) {
            return big;
        }

        if (target == java.math.BigDecimal.class) {
            return new java.math.BigDecimal(big);
        }

        if (big.bitLength() > 63 || exact && !fits(big.longValue(), target)) {
            throw doesNotFit(token, target);
        }

        return big.longValue();
    }

    private static boolean fits(long value, Class<?> target) {
        if (target == int.class || target == Integer.class) {
            return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE;
        }

        if (target == short.class || target == Short.class) {
            return value >= Short.MIN_VALUE && value <= Short.MAX_VALUE;
        }

        if (target == byte.class || target == Byte.class) {
            return value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE;
        }

        return true;
    }

    private static IllegalArgumentException doesNotFit(String token, Class<?> target) {
        return new IllegalArgumentException("The literal " + token + " is out of range for " + (target == null ? "a long" : "a " + target.getSimpleName()));
    }

    /** what is wrong with a number whatever field it is for: the range is checked where the type of the field is known */
    static void checkSyntax(String token) {
        Matcher m = NUMBER.matcher(token);

        if (m.matches() && m.group(2).equalsIgnoreCase("l")) {
            number(token);
        }
    }

    static boolean isZero(String token) {
        Matcher m = NUMBER.matcher(token);
        return m.matches() && new java.math.BigDecimal(m.group(1)).signum() == 0;
    }

    /**
     * The text with the content of every string literal replaced by one placeholder character each, the quotes stay. The result has the length of the input, so an
     * index that is found in it is an index in the input: this is how keywords, operators, commas and parentheses are searched without hitting one inside a literal.
     */
    static String maskStrings(String text) {
        StringBuilder out = new StringBuilder(text.length());
        boolean inside = false;

        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);

            if (c == '\'') {
                inside = !inside;
                out.append(c);
            } else {
                out.append(inside ? MASK : c);
            }
        }

        return out.toString();
    }

    /** the content of a string literal with {@code ''} turned into {@code '} */
    static String unquote(String literal) {
        return literal.substring(1, literal.length() - 1).replace("''", "'");
    }

    static boolean isStringLiteral(String operand) {
        return operand.length() >= 2 && operand.charAt(0) == '\'' && operand.charAt(operand.length() - 1) == '\'';
    }

    /** whether the operand is {@code (item, item, ...)} */
    static boolean isList(String operand) {
        return operand.length() >= 2 && operand.charAt(0) == '(' && operand.charAt(operand.length() - 1) == ')';
    }

    /** the items of {@code (a, 'b,c', :p)} as written, split at the commas outside of string literals */
    static List<String> splitList(String list) {
        String inner = list.substring(1, list.length() - 1);
        String masked = maskStrings(inner);
        List<String> items = new ArrayList<>();
        int start = 0;

        for (int i = 0; i <= masked.length(); i++) {
            if (i == masked.length() || masked.charAt(i) == ',') {
                String item = inner.substring(start, i).trim();

                if (!item.isEmpty()) {
                    items.add(item);
                }

                start = i + 1;
            }
        }

        return items;
    }

    /**
     * whether the operand is a single unquoted name such as {@code PENDING}. The parser cannot know what it is: it is accepted as the constant of an enum when the field of the
     * condition is an enum that has it, see {@link JdqlMethodBridge}, and refused at execution otherwise
     */
    static boolean isBareName(String operand) {
        return BARE_NAME.matcher(operand).matches();
    }

    /** whether the operand is a name with dots, the way an enum constant is written in a query: {@code com.example.Kind.PRIME} */
    static boolean isQualifiedName(String operand) {
        return QUALIFIED_NAME.matcher(operand).matches();
    }

    /** the constant of {@code com.example.Kind.PRIME}: Morphium stores an enum by its name */
    static String constantName(String qualifiedName) {
        return qualifiedName.substring(qualifiedName.lastIndexOf('.') + 1);
    }
}
