package de.caluga.morphium.driver.bson;

import de.caluga.morphium.driver.MorphiumDriverException;

import java.util.regex.Pattern;

/**
 * MOR-133: the one mapping between the flags of a {@link Pattern} and the option letters of a MongoDB regular expression. Every place that writes, reads or evaluates
 * regex options goes through this class (BsonEncoder, BsonDecoder, {@code MongoField.matches(Pattern)}, the query evaluation of the InMemoryDriver, the {@code $regex*}
 * expressions).
 *
 * <table>
 * <caption>the mapping</caption>
 * <tr><th>Java flag</th><th>option</th></tr>
 * <tr><td>CASE_INSENSITIVE</td><td>i</td></tr>
 * <tr><td>MULTILINE</td><td>m</td></tr>
 * <tr><td>DOTALL</td><td>s</td></tr>
 * <tr><td>UNICODE_CASE</td><td>u</td></tr>
 * <tr><td>COMMENTS</td><td>x</td></tr>
 * <tr><td>UNIX_LINES</td><td>none: it is what mongod does anyway</td></tr>
 * <tr><td>LITERAL, CANON_EQ, UNICODE_CHARACTER_CLASS</td><td>refused, MongoDB has no option for them</td></tr>
 * </table>
 *
 * <p>Known limits, by design:
 * <ul>
 * <li>Java's CASE_INSENSITIVE without UNICODE_CASE (ASCII-only case folding) cannot be expressed: the {@code i} of mongod is always Unicode-wide ({@code ^\u00e4$} with
 * {@code i} matches "\u00c4"). The InMemoryDriver evaluates {@code i} the way mongod does, see {@link #matchFlags(int)}.</li>
 * <li>{@code u} is written and read back, but changes nothing on the server.</li>
 * <li>COMMENTS is not exactly the {@code x} of PCRE: the two differ inside character classes and at a {@code \r}.</li>
 * <li>A stored regular expression with the option {@code l} or with a letter this class does not know loses that letter when it is read and written back.</li>
 * <li>A BSON regex literal with a bad option letter that a client sends to PoppyDB cannot be refused once it is decoded: the letter is gone then.</li>
 * </ul>
 */
public final class RegexOptions {
    /** the error code of mongod for a bad option letter */
    public static final int INVALID_FLAG_CODE = 51108;

    private static final int SUPPORTED = Pattern.CASE_INSENSITIVE | Pattern.MULTILINE | Pattern.DOTALL | Pattern.UNICODE_CASE | Pattern.COMMENTS | Pattern.UNIX_LINES;

    private RegexOptions() {
    }

    /**
     * The option letters for the flags of a Pattern ({@code Pattern.flags()}), in alphabetical order. Flags that were set inline in the pattern ({@code (?i)} at its start)
     * show up in {@code flags()} as well and are treated the same.
     *
     * @throws IllegalArgumentException for a flag MongoDB has no option for; the message names the flag
     */
    public static String fromFlags(int javaFlags) {
        // UNICODE_CHARACTER_CLASS first: Pattern.flags() reports UNICODE_CASE with it
        if ((javaFlags & Pattern.UNICODE_CHARACTER_CLASS) != 0) {
            throw refused("UNICODE_CHARACTER_CLASS");
        }

        if ((javaFlags & Pattern.LITERAL) != 0) {
            throw refused("LITERAL");
        }

        if ((javaFlags & Pattern.CANON_EQ) != 0) {
            throw refused("CANON_EQ");
        }

        if ((javaFlags & ~SUPPORTED) != 0) {
            throw refused("0x" + Integer.toHexString(javaFlags & ~SUPPORTED));
        }

        StringBuilder options = new StringBuilder(5);

        if ((javaFlags & Pattern.CASE_INSENSITIVE) != 0) {
            options.append('i');
        }

        if ((javaFlags & Pattern.MULTILINE) != 0) {
            options.append('m');
        }

        if ((javaFlags & Pattern.DOTALL) != 0) {
            options.append('s');
        }

        if ((javaFlags & Pattern.UNICODE_CASE) != 0) {
            options.append('u');
        }

        if ((javaFlags & Pattern.COMMENTS) != 0) {
            options.append('x');
        }

        return options.toString();
    }

    private static IllegalArgumentException refused(String flag) {
        return new IllegalArgumentException("Pattern flag " + flag + " cannot be sent to MongoDB: a regular expression there knows the options i, m, s, u and x only");
    }

    /**
     * The flags for the options of a stored regular expression. i, m, s, u and x map back; every other letter (also {@code l}) is ignored, repeated and unsorted letters
     * are fine.
     */
    public static int toFlagsLenient(String options) {
        int flags = 0;

        if (options == null) {
            return flags;
        }

        for (int i = 0; i < options.length(); i++) {
            flags |= flagOf(options.charAt(i));
        }

        return flags;
    }

    /**
     * The flags for the options of a query ({@code $options}, the {@code options} of {@code $regexMatch}, {@code $regexFind}, {@code $regexFindAll}). The letters i, m, s,
     * x and u, case-sensitive, repeated and unsorted; anything else is refused as mongod refuses it.
     *
     * @throws MorphiumDriverException code 51108, "invalid flag in regex options: c"
     */
    public static int toFlagsStrict(String options) {
        int flags = 0;

        if (options == null) {
            return flags;
        }

        for (int i = 0; i < options.length(); i++) {
            int flag = flagOf(options.charAt(i));

            if (flag == 0) {
                MorphiumDriverException ex = new MorphiumDriverException("invalid flag in regex options: " + options.charAt(i));
                ex.setMongoCode(INVALID_FLAG_CODE);
                throw ex;
            }

            flags |= flag;
        }

        return flags;
    }

    private static int flagOf(char option) {
        switch (option) {
            case 'i':
                return Pattern.CASE_INSENSITIVE;

            case 'm':
                return Pattern.MULTILINE;

            case 's':
                return Pattern.DOTALL;

            case 'u':
                return Pattern.UNICODE_CASE;

            case 'x':
                return Pattern.COMMENTS;

            default:
                return 0;
        }
    }

    /**
     * The flags the InMemoryDriver compiles a regular expression with, so that it matches as mongod does: the flags of the value, UNICODE_CASE whenever CASE_INSENSITIVE
     * is set (the {@code i} of mongod is Unicode-wide), and always UNIX_LINES (for mongod only {@code \n} ends a line).
     */
    public static int matchFlags(int valueFlags) {
        int flags = valueFlags | Pattern.UNIX_LINES;

        if ((flags & Pattern.CASE_INSENSITIVE) != 0) {
            flags |= Pattern.UNICODE_CASE;
        }

        return flags;
    }

    /**
     * The flags of a Pattern that is restored from a dump of the InMemoryDriver. LITERAL is dropped: no Pattern with it can be stored any more, in an old dump it can only
     * have come from the old decoder, which read the option {@code l} as LITERAL.
     */
    public static int restoredFlags(int dumpedFlags) {
        return dumpedFlags & ~Pattern.LITERAL;
    }
}
