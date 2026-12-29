package de.caluga.morphium.driver.bson;

import org.bson.types.Binary;

/**
 * The content of a BSON binary (type 0x05), which is a {@code byte[]} for subtype 0 and may be an {@link Binary} for any subtype (GH-626).
 */
public final class BinaryData {
    private BinaryData() {
    }

    /**
     * @return the payload of a {@code byte[]} or of a {@link Binary} of any subtype, {@code null} for everything else; for the readers that only want the bytes
     */
    public static byte[] bytesOf(Object o) {
        if (o instanceof byte[] b) {
            return b;
        }

        return o instanceof Binary b ? b.getData() : null;
    }

    /**
     * @return the payload of a value of the generic subtype 0 ({@code byte[]} or {@link Binary}), {@code null} for everything else; for comparisons, where another
     *         subtype is another value
     */
    public static byte[] genericBytesOf(Object o) {
        if (o instanceof byte[] b) {
            return b;
        }

        return o instanceof Binary b && b.getType() == 0 ? b.getData() : null;
    }
}
