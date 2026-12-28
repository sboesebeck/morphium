package de.caluga.morphium.driver.bson;

import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * GitHub #603: BSON type 0x0f (JavaScript code with scope) is {@code int32 total length including itself, string, scope document}.
 */
@Tag("core")
public class BsonEncoderCodeWithScopeTest {

    /** a u-umlaut, a euro sign and a surrogate pair: 2, 3 and 4 bytes in UTF-8 */
    private static final String SCRIPT = "return '\u00fc\u20ac\ud83d\ude00' + x;";

    @Test
    public void theBytesAreThoseOfTheSpecification() throws IOException {
        byte[] code = SCRIPT.getBytes(StandardCharsets.UTF_8);
        // {x: 1}: int32 12, type int32, "x", 1, terminator
        byte[] scope = {12, 0, 0, 0, 0x10, 'x', 0, 1, 0, 0, 0, 0};
        ByteArrayOutputStream value = new ByteArrayOutputStream();
        value.write(0x0f);
        value.write(new byte[] {'f', 0});
        int32(value, 4 + 4 + code.length + 1 + scope.length);
        int32(value, code.length + 1);
        value.write(code);
        value.write(0);
        value.write(scope);
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        int32(expected, 4 + value.size() + 1);
        value.writeTo(expected);
        expected.write(0);

        assertArrayEquals(expected.toByteArray(), BsonEncoder.encodeDocument(Doc.of("f", new MongoJSScript(SCRIPT, Doc.of("x", 1)))));
    }

    @Test
    public void aRoundTripKeepsTheScriptTheScopeAndTheFollowingFields() throws IOException {
        Map<String, Object> doc = Doc.of("f", new MongoJSScript(SCRIPT, Doc.of("x", 1, "y", "\u00e4")), "after", "still here",
            "nested", Doc.of("g", new MongoJSScript("a", Doc.of()), "n", 2));
        Map<String, Object> read = BsonDecoder.decodeDocument(BsonEncoder.encodeDocument(doc));
        MongoJSScript f = (MongoJSScript) read.get("f");

        assertEquals(SCRIPT, f.getJs());
        assertEquals(Doc.of("x", 1, "y", "\u00e4"), f.getContext());
        assertEquals("still here", read.get("after"));
        Map<?, ?> nested = (Map<?, ?>) read.get("nested");
        assertEquals("a", ((MongoJSScript) nested.get("g")).getJs());
        assertEquals(2, nested.get("n"));
    }

    private static void int32(ByteArrayOutputStream out, int v) {
        for (int i = 0; i < 4; i++) {
            out.write(v >>> (8 * i));
        }
    }
}
