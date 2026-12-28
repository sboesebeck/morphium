package de.caluga.morphium.json;

import de.caluga.morphium.MorphiumException;

/**
 * A text that is no JSON. The message says what is wrong and at which character, it never quotes the text: it can be a password or the content of a document.
 */
public class JsonParseException extends MorphiumException {
    private static final long serialVersionUID = 1L;

    private final long position;

    public JsonParseException(String reason, long position) {
        super(reason + " at position " + position);
        this.position = position;
    }

    /** @return the index of the first character of what was not expected, counted from 0 */
    public long getPosition() {
        return position;
    }
}
