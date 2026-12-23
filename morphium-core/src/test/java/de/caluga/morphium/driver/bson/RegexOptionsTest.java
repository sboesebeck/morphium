package de.caluga.morphium.driver.bson;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-133: one mapping between the flags of a Pattern and the option letters of a MongoDB regular expression, and a Pattern that survives BsonEncoder and BsonDecoder with
 * every supported flag and every combination of them.
 */
@Tag("core")
public class RegexOptionsTest {
    private static final int[] FLAGS = {Pattern.CASE_INSENSITIVE, Pattern.MULTILINE, Pattern.DOTALL, Pattern.UNICODE_CASE, Pattern.COMMENTS};
    private static final char[] LETTERS = {'i', 'm', 's', 'u', 'x'};

    private static int flagsOf(int combination) {
        int flags = 0;

        for (int bit = 0; bit < FLAGS.length; bit++) {
            if ((combination & (1 << bit)) != 0) {
                flags |= FLAGS[bit];
            }
        }

        return flags;
    }

    private static String lettersOf(int combination) {
        StringBuilder letters = new StringBuilder();

        for (int bit = 0; bit < LETTERS.length; bit++) {
            if ((combination & (1 << bit)) != 0) {
                letters.append(LETTERS[bit]);
            }
        }

        return letters.toString();
    }

    @Test
    public void all32CombinationsAreWrittenAlphabeticallyAndReadBack() {
        for (int combination = 0; combination < 32; combination++) {
            int flags = flagsOf(combination);
            String options = RegexOptions.fromFlags(flags);
            assertEquals(lettersOf(combination), options, "flags " + flags);
            assertEquals(flags, RegexOptions.toFlagsLenient(options), "lenient round trip of " + options);
            assertEquals(flags, RegexOptions.toFlagsStrict(options), "strict round trip of " + options);
        }
    }

    @Test
    public void aPatternSurvivesEncoderAndDecoderWithAll32Combinations() throws Exception {
        for (int combination = 0; combination < 32; combination++) {
            int flags = flagsOf(combination);
            // COMMENTS ignores the blank and the comment of the pattern; the text must survive as it is
            Pattern original = Pattern.compile("^a b.c # d$", flags);
            byte[] bytes = BsonEncoder.encodeDocument(Doc.of("p", original));
            Map<String, Object> decoded = BsonDecoder.decodeDocument(bytes);
            Pattern back = (Pattern) decoded.get("p");
            assertEquals(original.pattern(), back.pattern(), "pattern of combination " + lettersOf(combination));
            assertEquals(flags, back.flags(), "flags of combination " + lettersOf(combination));
        }
    }

    @Test
    public void optionsOfAStoredValueAreReadLeniently() {
        assertEquals("imsux", RegexOptions.fromFlags(RegexOptions.toFlagsLenient("xusmi")), "unsorted");
        assertEquals("im", RegexOptions.fromFlags(RegexOptions.toFlagsLenient("mimimi")), "repeated");
        assertEquals("i", RegexOptions.fromFlags(RegexOptions.toFlagsLenient("li")), "l is not LITERAL, it is ignored");
        assertEquals(0, RegexOptions.toFlagsLenient("l"), "l alone");
        assertEquals("x", RegexOptions.fromFlags(RegexOptions.toFlagsLenient("x")), "x is COMMENTS");
        assertEquals(Pattern.COMMENTS, RegexOptions.toFlagsLenient("x"));
        assertEquals("s", RegexOptions.fromFlags(RegexOptions.toFlagsLenient("qsZ")), "unknown letters are ignored");
        assertEquals(0, RegexOptions.toFlagsLenient("I"), "letters are case-sensitive");
        assertEquals(0, RegexOptions.toFlagsLenient(""));
        assertEquals(0, RegexOptions.toFlagsLenient(null));
    }

    @Test
    public void theDecoderIgnoresLAndReadsX() throws Exception {
        // element 0x0b, name "p", pattern "a.b", options "lx"
        byte[] element = {0x0b, 'p', 0, 'a', '.', 'b', 0, 'l', 'x', 0};
        byte[] bytes = new byte[4 + element.length + 1];
        bytes[0] = (byte) bytes.length;
        System.arraycopy(element, 0, bytes, 4, element.length);
        Pattern back = (Pattern) BsonDecoder.decodeDocument(bytes).get("p");
        assertEquals("a.b", back.pattern());
        assertEquals(Pattern.COMMENTS, back.flags(), "l is ignored (it was read as LITERAL), x is COMMENTS (it was dropped)");
    }

    @Test
    public void optionsOfAQueryAreReadStrictly() {
        assertEquals(Pattern.CASE_INSENSITIVE | Pattern.MULTILINE | Pattern.DOTALL | Pattern.COMMENTS | Pattern.UNICODE_CASE, RegexOptions.toFlagsStrict("xusmi"), "unsorted");
        assertEquals(Pattern.CASE_INSENSITIVE | Pattern.MULTILINE, RegexOptions.toFlagsStrict("mimimi"), "repeated");
        assertEquals(Pattern.UNICODE_CASE, RegexOptions.toFlagsStrict("u"), "u is accepted");
        assertEquals(0, RegexOptions.toFlagsStrict(""));
        assertEquals(0, RegexOptions.toFlagsStrict(null));

        for (String bad : new String[] {"q", "l", "I", "iq", "i m", "M"}) {
            MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> RegexOptions.toFlagsStrict(bad), bad);
            assertEquals(51108, e.getMongoCode(), bad);
            char offending = bad.replaceAll("[imsxu]", "").charAt(0);
            assertEquals("invalid flag in regex options: " + offending, e.getMessage(), bad);
        }
    }

    @Test
    public void everyRefusedJavaFlagNamesItself() {
        Map<String, Integer> refused = Map.of("LITERAL", Pattern.LITERAL, "CANON_EQ", Pattern.CANON_EQ, "UNICODE_CHARACTER_CLASS", Pattern.UNICODE_CHARACTER_CLASS);

        for (var entry : refused.entrySet()) {
            // through a Pattern: its flags() may report more than was asked for (UNICODE_CHARACTER_CLASS reports UNICODE_CASE, too)
            int flags = Pattern.compile("a", entry.getValue() | Pattern.CASE_INSENSITIVE).flags();
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> RegexOptions.fromFlags(flags), entry.getKey());
            assertTrue(e.getMessage().contains(entry.getKey()), entry.getKey() + ": " + e.getMessage());

            for (String other : refused.keySet()) {
                if (!other.equals(entry.getKey()) && !entry.getKey().contains(other)) {
                    assertTrue(!e.getMessage().contains(other), entry.getKey() + " only: " + e.getMessage());
                }
            }

            IllegalArgumentException fromEncoder = assertThrows(IllegalArgumentException.class, () -> BsonEncoder.encodeDocument(Doc.of("p", Pattern.compile("a", entry.getValue()))),
                                                    "the encoder refuses " + entry.getKey());
            assertTrue(fromEncoder.getMessage().contains(entry.getKey()), fromEncoder.getMessage());
        }
    }

    @Test
    public void inlineFlagsAreTreatedLikeFlags() {
        assertEquals("is", RegexOptions.fromFlags(Pattern.compile("(?is)a.b").flags()));
        assertThrows(IllegalArgumentException.class, () -> RegexOptions.fromFlags(Pattern.compile("(?U)a").flags()));
    }

    @Test
    public void unixLinesIsAcceptedAndWritesNoLetter() throws Exception {
        assertEquals("", RegexOptions.fromFlags(Pattern.UNIX_LINES));
        assertEquals("im", RegexOptions.fromFlags(Pattern.UNIX_LINES | Pattern.MULTILINE | Pattern.CASE_INSENSITIVE));
        byte[] bytes = BsonEncoder.encodeDocument(Doc.of("p", Pattern.compile("a$", Pattern.UNIX_LINES | Pattern.MULTILINE)));
        assertEquals(Pattern.MULTILINE, ((Pattern) BsonDecoder.decodeDocument(bytes).get("p")).flags());
    }

    @Test
    public void matchFlagsAreWhatMongodDoes() {
        assertEquals(Pattern.UNIX_LINES, RegexOptions.matchFlags(0), "only \\n ends a line");
        assertEquals(Pattern.UNIX_LINES | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE, RegexOptions.matchFlags(Pattern.CASE_INSENSITIVE), "i is Unicode-wide");
        assertEquals(Pattern.UNIX_LINES | Pattern.UNICODE_CASE, RegexOptions.matchFlags(Pattern.UNICODE_CASE), "u alone does not fold case");
        assertEquals(Pattern.UNIX_LINES | Pattern.MULTILINE | Pattern.DOTALL | Pattern.COMMENTS, RegexOptions.matchFlags(Pattern.MULTILINE | Pattern.DOTALL | Pattern.COMMENTS));
        assertTrue(Pattern.compile("^\u00e4$", RegexOptions.matchFlags(Pattern.CASE_INSENSITIVE)).matcher("\u00c4").find());
        assertTrue(!Pattern.compile("a$", RegexOptions.matchFlags(Pattern.MULTILINE)).matcher("a\r\nb").find());
        assertTrue(Pattern.compile("a$", RegexOptions.matchFlags(Pattern.MULTILINE)).matcher("a\nb").find());
    }

    @Test
    public void aRestoredPatternLosesLiteralOnly() {
        assertEquals(Pattern.CASE_INSENSITIVE, RegexOptions.restoredFlags(Pattern.CASE_INSENSITIVE | Pattern.LITERAL));
        assertEquals(Pattern.DOTALL | Pattern.UNIX_LINES, RegexOptions.restoredFlags(Pattern.DOTALL | Pattern.UNIX_LINES));
    }
}
